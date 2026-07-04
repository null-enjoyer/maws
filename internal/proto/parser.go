package proto

import (
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

// maskCopyThreshold is the chunk size at or above which unmasking with the
// fused frame.MaskCopy single pass beats copy followed by an in-place
// frame.Mask. Below it the copy is a vectorized memmove and the mask pass
// re-reads data still hot in L1, so two passes win; above it the second pass
// costs a full cache round-trip and fusion wins outright (2.6x at 2 MiB
// chunks - see BenchmarkMaskCopy/BenchmarkCopyThenMask in internal/frame).
const maskCopyThreshold = 64 << 10

// maskInto copies src into dst (which must be exactly len(src) bytes) while
// unmasking, choosing the fused or two-pass strategy by chunk size. It returns
// the rolling key position for the next chunk, like frame.Mask.
func maskInto(key [4]byte, pos int, dst, src []byte) int {
	if len(src) >= maskCopyThreshold {
		return frame.MaskCopy(key, pos, dst, src)
	}
	copy(dst, src)
	return frame.Mask(key, pos, dst)
}

const (
	finBit   byte = 0x80
	maskBit  byte = 0x80
	len7Bits byte = 0x7f
)

// Parser is the push-mode WebSocket frame parser. Parse is fed byte slices as
// they arrive off the wire and drives a per-connection state machine, emitting
// completed messages and control frames through a Sink. All decoding state
// (partial header, partial frame, in-progress fragmented message, pooled output
// buffers) persists on the Parser between calls, so a single logical frame or
// message may span many Parse invocations.
type Parser struct {
	cfg Config

	// Incremental fixed/extended header accumulation. hdrNeed is the total
	// header size, learned once the first 2 bytes are in.
	hdr     [frame.MaxHeaderSize]byte
	hdrLen  int
	hdrNeed int

	// Current frame state, valid while inFrame.
	inFrame   bool
	remaining int64 // payload bytes of the current frame not yet consumed
	masked    bool
	maskKey   [4]byte
	maskPos   int // rolling mask offset across split reads of one frame
	opcode    frame.Opcode
	fin       bool

	// Current message (data) state, spanning continuation frames.
	msgType    MessageType
	compressed bool
	canAlias   bool  // current frame is eligible for the zero-copy fast path
	msgCount   int64 // total payload bytes counted toward the read limit
	msgBuf     []byte
	compBuf    []byte
	inflated   []byte
	utf8       utf8x.Validator

	midRef   *[]byte // pooled mid buffer currently backing msgBuf, if any
	bigRef   *[]byte // pooled big buffer currently backing msgBuf, if any
	peakHint int     // largest message seen, used to presize future reassembly buffers

	compRef      *[]byte // pooled mid buffer backing compBuf, if any
	inflatedRef  *[]byte // pooled mid buffer backing inflated, if any
	inflatedHint int     // previous inflated size, used to presize the output
	compHint     int     // previous compressed size, used to presize compBuf

	// Control-frame payload accumulation (payloads are <= 125 bytes).
	ctlBuf [frame.MaxControlPayload]byte
	ctlLen int
}

func NewParser(cfg Config) *Parser { return &Parser{cfg: cfg} }

// InMessage reports whether the parser is partway through a (possibly
// fragmented) data message: either bytes of the current frame remain, or a data
// frame has established a message type whose final FIN has not yet arrived.
func (p *Parser) InMessage() bool { return p.remaining > 0 || p.msgType != 0 }

// Parse consumes as many bytes from in as it can, invoking sink for each
// completed message and control frame, and returns the count consumed. A nil
// error with consumed < len(in) cannot happen on a complete frame boundary; a
// short return signals that more bytes are required to finish a partial header
// or partial frame, so the caller re-presents the unconsumed tail on the next
// read. A non-nil error is fatal for the connection.
func (p *Parser) Parse(in []byte, sink Sink) (consumed int, err error) {
	i := 0
	for i < len(in) {
		if !p.inFrame {
			// Fast path: nothing staged and the complete header is already in
			// this input - validate and decode it straight from in, skipping
			// the byte-wise accumulation into p.hdr. This is the steady-state
			// shape (frames rarely straddle reads), so the per-frame header
			// cost matters for small-message throughput.
			if p.hdrLen == 0 && len(in)-i >= frame.MinHeaderSize {
				if need := frame.HeaderSize(in[i], in[i+1]); len(in)-i >= need {
					// Consumed counts on error mirror the slow path: the fixed
					// 2 bytes are consumed before validation, the full header
					// before decoding.
					if e := p.validateFixedHeader(in[i], in[i+1]); e != nil {
						return i + 2, e
					}
					if e := p.beginFrame(in[i : i+need]); e != nil {
						return i + need, e
					}
					i += need
				}
			}
			if !p.inFrame {
				// Slow path: a header straddling reads. Read the 2-byte fixed
				// header first: its length/mask bits determine how many further
				// header bytes are needed.
				for p.hdrLen < 2 && i < len(in) {
					p.hdr[p.hdrLen] = in[i]
					p.hdrLen++
					i++
				}
				if p.hdrLen < 2 {
					return i, nil
				}
				// Validate before reading the variable-length tail so malformed
				// frames are rejected without buffering their (possibly huge) length.
				if p.hdrNeed == 0 {
					if e := p.validateFixedHeader(p.hdr[0], p.hdr[1]); e != nil {
						return i, e
					}
					p.hdrNeed = frame.HeaderSize(p.hdr[0], p.hdr[1])
				}
				for p.hdrLen < p.hdrNeed && i < len(in) {
					p.hdr[p.hdrLen] = in[i]
					p.hdrLen++
					i++
				}
				if p.hdrLen < p.hdrNeed {
					return i, nil
				}
				if e := p.beginFrame(p.hdr[:p.hdrNeed]); e != nil {
					return i, e
				}
			}
		}

		avail := int64(len(in) - i)
		// Dispatch the frame body by class. Each consumer returns with inFrame
		// still set when the input ran out mid-frame; in that case yield and
		// wait for the next read to deliver the rest.
		if p.opcode.IsControl() {
			n, e := p.consumeControl(in[i:], sink)
			i += n
			if e != nil {
				return i, e
			}
			if p.inFrame {
				return i, nil
			}
			continue
		}
		if p.compressed {
			n, e := p.consumeCompressed(in[i:], avail, sink)
			i += n
			if e != nil {
				return i, e
			}
			if p.inFrame {
				return i, nil
			}
			continue
		}
		n, e := p.consumeData(in[i:], avail, sink)
		i += n
		if e != nil {
			return i, e
		}
		if p.inFrame {
			return i, nil
		}
	}
	return i, nil
}

// validateFixedHeader checks the two fixed header bytes, before the full header
// length is known: RSV bits, opcode legality, control-frame constraints,
// continuation ordering, and the client/server mask rule.
func (p *Parser) validateFixedHeader(b0, b1 byte) error {
	op := frame.Opcode(b0 & 0x0f)

	// RSV1 (per-message-deflate) is permitted only on the first frame of a
	// message (msgType == 0) when deflate was negotiated; RSV2/RSV3 never are.
	rsv1OK := p.cfg.Deflate && p.msgType == 0 && (op == frame.OpText || op == frame.OpBinary)
	if b0&(frame.RSV2Bit|frame.RSV3Bit) != 0 || (b0&frame.RSV1Bit != 0 && !rsv1OK) {
		return protoErr("RSV bit set without negotiated extension")
	}
	masked := b1&maskBit != 0
	switch {
	case op.IsReserved():
		return protoErr("reserved opcode")
	case op.IsControl():
		if b0&finBit == 0 {
			return protoErr("fragmented control frame")
		}
		if b1&len7Bits > frame.MaxControlPayload {
			return protoErr("control frame payload too long")
		}
	case op == frame.OpContinuation:
		if p.msgType == 0 {
			return protoErr("unexpected continuation frame")
		}
	default:
		if p.msgType != 0 {
			return protoErr("expected continuation frame")
		}
	}
	if masked != p.cfg.IsServer {
		if p.cfg.IsServer {
			return protoErr("unmasked frame from client")
		}
		return protoErr("masked frame from server")
	}
	return nil
}

// beginFrame decodes the complete header bytes (staged in p.hdr on the slow
// path, or aliased directly from the input on the fast path) into per-frame
// state and, for the first frame of a data message, initializes message-level
// state: type, compression flag, UTF-8 validator, output buffers, and
// read-limit counter.
func (p *Parser) beginFrame(hdr []byte) error {
	h, _, err := frame.DecodeHeader(hdr)
	if err != nil {
		return protoErr("invalid frame length encoding")
	}
	p.remaining = h.Length
	p.masked = h.Masked
	p.maskKey = h.MaskKey
	p.maskPos = 0
	p.opcode = h.Opcode
	p.fin = h.FIN
	p.inFrame = true

	if h.Opcode.IsControl() {
		p.ctlLen = 0
		return nil
	}
	// Continuation frames extend the in-flight message; a data frame starts a
	// fresh one and resets all message-level state.
	if h.Opcode == frame.OpContinuation {
		p.msgCount += h.Length
	} else {
		p.msgCount = h.Length
		p.compressed = h.RSV1
		if h.Opcode == frame.OpText {
			p.msgType = Text
			p.utf8.Reset()
		} else {
			p.msgType = Binary
		}
		p.msgBuf = p.msgBuf[:0]
		p.compBuf = p.compBuf[:0]
		// Size hint for the compressed coalescing buffer: the exact frame length
		// for an unfragmented frame, otherwise the previous message's compressed
		// size since the total is not yet known.
		var size int
		if h.FIN {
			if h.Length <= int64(pool.MaxMid) {
				size = int(h.Length)
			}
		} else {
			size = p.compHint
		}
		if p.compressed && size >= pool.MinMid && size <= pool.MaxMid &&
			(p.cfg.ReadLimit <= 0 || int64(size) <= p.cfg.ReadLimit) {
			p.compRef = pool.GetMid(size)
			p.compBuf = (*p.compRef)[:0]
		}
		// A single unfragmented, uncompressed frame can be delivered by aliasing
		// the caller's buffer (see consumeData). Pre-grow msgBuf to the exact
		// length anyway as a fallback: if the frame arrives split across reads
		// the alias path is disabled and this avoids repeated reallocation.
		p.canAlias = h.FIN && !p.compressed
		if p.canAlias && int64(cap(p.msgBuf)) < h.Length && h.Length <= presizeCap {
			p.msgBuf = make([]byte, 0, h.Length)
		}
	}
	if p.cfg.ReadLimit > 0 && p.msgCount > p.cfg.ReadLimit {
		return &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
	}
	return nil
}

// consumeControl accumulates a control frame's payload into the fixed ctlBuf,
// and once complete unmasks it in one pass and dispatches ping/pong/close.
// Control frames are never fragmented, so the whole payload is unmasked at once.
func (p *Parser) consumeControl(src []byte, sink Sink) (int, error) {
	take := int64(len(src))
	if take > p.remaining {
		take = p.remaining
	}
	copy(p.ctlBuf[p.ctlLen:], src[:int(take)])
	p.ctlLen += int(take)
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil
	}
	payload := p.ctlBuf[:p.ctlLen]
	if p.masked {
		frame.Mask(p.maskKey, 0, payload)
	}
	op := p.opcode
	p.endFrame()
	switch op {
	case frame.OpPing:
		return int(take), sink.Control(Ping, payload)
	case frame.OpPong:
		return int(take), sink.Control(Pong, payload)
	default:
		return int(take), p.handleClose(payload)
	}
}

// consumeData handles uncompressed data frames. When the entire frame is
// present in src and nothing has been buffered yet, it takes the zero-copy fast
// path: the payload is unmasked in place and handed to the sink as an alias of
// the caller's buffer. Otherwise it coalesces into msgBuf (growing via
// growMsgBuf), validating UTF-8 incrementally for text messages.
func (p *Parser) consumeData(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}

	// Zero-copy fast path: an entire unfragmented frame is available in one
	// slice and nothing has been buffered, so deliver the payload as an alias
	// without copying into msgBuf. Requires full UTF-8 validation up front since
	// the buffer is not retained after the sink returns.
	if p.canAlias && len(p.msgBuf) == 0 && take == p.remaining {
		payload := src[:int(take)]
		if p.masked {
			frame.Mask(p.maskKey, 0, payload)
		}
		if p.msgType == Text {
			if !p.utf8.Feed(payload) || !p.utf8.Done() {
				return int(take), &ProtocolError{Status: StatusInvalidPayload, Reason: "invalid UTF-8 in text message"}
			}
		}
		mt := p.msgType
		p.endFrame()
		p.endMessage()
		return int(take), sink.Message(mt, payload)
	}

	// Frame arrived in pieces (or a message already buffered): fall back to the
	// copy-and-coalesce path for the remainder of this message.
	p.canAlias = false
	start := len(p.msgBuf)
	need := start + int(take)
	if need > cap(p.msgBuf) {
		p.growMsgBuf(start, need)
	}
	p.msgBuf = p.msgBuf[:need]
	if p.masked {
		p.maskPos = maskInto(p.maskKey, p.maskPos, p.msgBuf[start:], src[:int(take)])
	} else {
		copy(p.msgBuf[start:], src[:int(take)])
	}
	if p.msgType == Text {
		if !p.utf8.Feed(p.msgBuf[start:]) {
			return int(take), &ProtocolError{Status: StatusInvalidPayload, Reason: "invalid UTF-8 in text message"}
		}
	}
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil
	}
	if !p.fin {
		p.endFrame()
		return int(take), nil
	}
	if p.msgType == Text && !p.utf8.Done() {
		return int(take), &ProtocolError{Status: StatusInvalidPayload, Reason: "invalid UTF-8 in text message"}
	}
	mt := p.msgType
	data := p.msgBuf
	midRef := p.midRef
	bigRef := p.bigRef
	p.endFrame()
	// Remember message sizes above the heap-retain threshold so the next pooled
	// reassembly (mid or big tier) can be presized in one shot. Bounded by the
	// read limit, which already caps len(data).
	if len(data) > peakBufThreshold {
		p.peakHint = len(data)
	}
	// A pooled buffer (mid or big) is returned only after the sink has consumed
	// the data it backs; capture the refs locally and nil the fields before the
	// synchronous sink call so the buffer stays valid for its whole duration.
	p.midRef = nil
	p.bigRef = nil
	p.endMessage()
	err := sink.Message(mt, data)
	if midRef != nil {
		pool.PutMid(midRef)
	}
	if bigRef != nil {
		pool.PutBig(bigRef)
	}
	return int(take), err
}

// nextPow2 returns the smallest power of two >= n (and 1 for n <= 1).
func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

// growMsgBuf enlarges msgBuf to hold need bytes, preserving the start-byte
// prefix already written. It first predicts this message's final capacity
// (target) from peakHint and, when FIN is known, the exact final length, then
// routes to one of three tiers by that prediction:
//
//   - target <= peakBufThreshold (64 KiB): grow on the heap by powers of two
//     (floored at 512). These buffers are retained between messages by
//     shrinkPeak, so they must NOT be pooled (pooling would double-use them).
//     Routing by the predicted size keeps a message whose final length stays
//     small on the retained heap buffer even if a prior large message raised
//     peakHint.
//   - target <= pool.MaxMid (2 MiB): draw from the mid pool, tracked in
//     p.midRef. This is the fragmented mid-range reassembly band (e.g. gorilla's
//     ~4 KiB continuation frames) that previously bare-heap allocated on every
//     message because shrinkPeak drops anything > 64 KiB. Predicting from
//     peakHint lets the FIRST grow of a steady same-size message jump straight
//     to the full pooled buffer, skipping the heap-doubling ladder entirely, so
//     repeated messages reuse one pooled buffer at ~0 allocations.
//   - target > pool.MaxMid: draw from the big pool, tracked in p.bigRef.
//
// On a regrow the prefix is copied into the new buffer and the old pooled buffer
// is returned to its tier (releaseMsgRefs), including across the mid->big
// boundary.
func (p *Parser) growMsgBuf(start, need int) {
	target := need
	if p.peakHint > target {
		target = p.peakHint
	}
	if p.fin {
		if bound := start + int(p.remaining); bound < target {
			target = bound
		}
	}
	if target < need {
		target = need
	}

	if target <= peakBufThreshold {
		// Heap tier: retained across messages by shrinkPeak, so never pooled.
		newcap := nextPow2(target)
		if newcap < 512 {
			newcap = 512
		}
		if newcap < need {
			newcap = need
		}
		grown := make([]byte, start, newcap)
		copy(grown, p.msgBuf)
		p.msgBuf = grown
		return
	}

	if target <= pool.MaxMid {
		// Mid tier: floor to the smallest pooled class so the (64 KiB, 128 KiB)
		// sub-band still gets pooled-buffer headroom rather than an exact, unpooled
		// allocation. GetMid rounds up to a power-of-two class.
		if target < pool.MinMid {
			target = pool.MinMid
		}
		nb := pool.GetMid(target)
		copy((*nb)[:start], p.msgBuf[:start])
		p.releaseMsgRefs()
		p.midRef = nb
		p.msgBuf = (*nb)[:start]
		return
	}

	// Big tier: keep multiplicative (8x) headroom for the first big message,
	// before peakHint has had a chance to record its size; re-clamp to the exact
	// final length when FIN is known.
	if g := cap(p.msgBuf) * 8; g > target {
		target = g
		if p.fin {
			if bound := start + int(p.remaining); bound < target {
				target = bound
			}
		}
		if target < need {
			target = need
		}
	}
	nb := pool.GetBig(target)
	copy((*nb)[:start], p.msgBuf[:start])
	p.releaseMsgRefs()
	p.bigRef = nb
	p.msgBuf = (*nb)[:start]
}

// releaseMsgRefs returns whichever pooled buffer currently backs msgBuf (at most
// one of mid/big is ever set) to its tier and clears the field. Called on a
// regrow after the prefix has already been copied into the replacement buffer,
// so it is safe to recycle the old one, including when crossing the mid<->big
// boundary.
func (p *Parser) releaseMsgRefs() {
	if p.midRef != nil {
		pool.PutMid(p.midRef)
		p.midRef = nil
	}
	if p.bigRef != nil {
		pool.PutBig(p.bigRef)
		p.bigRef = nil
	}
}

// consumeCompressed coalesces a (possibly fragmented) per-message-deflate
// message into compBuf, then inflates the whole thing once FIN arrives. The
// compressed and inflated buffers are drawn from the mid pool when their sizes
// fall in range, presized from hints recorded on the previous message.
func (p *Parser) consumeCompressed(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}
	// Bound the buffered compressed input by the inflate cap: a small compressed
	// frame can expand past the read limit, but there is no point accumulating
	// more compressed bytes than could ever inflate within budget.
	capLimit := p.decompressCap()
	if len(p.compBuf) > capLimit {
		if p.compRef != nil {
			pool.PutMid(p.compRef)
			p.compRef = nil
			p.compBuf = nil
		}
		return int(take), &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
	}
	start := len(p.compBuf)
	need := start + int(take)
	if need > cap(p.compBuf) {
		// Grow with append semantics so a pooled compBuf keeps backing the slice
		// until its capacity is genuinely exceeded, exactly as append would.
		p.compBuf = slices.Grow(p.compBuf, int(take))
	}
	p.compBuf = p.compBuf[:need]
	if p.masked {
		p.maskPos = maskInto(p.maskKey, p.maskPos, p.compBuf[start:], src[:int(take)])
	} else {
		copy(p.compBuf[start:], src[:int(take)])
	}
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil
	}
	if !p.fin {
		p.endFrame()
		return int(take), nil
	}
	// FIN reached: inflate the coalesced payload in one shot. Seed the output
	// from a pooled buffer sized by the previous message's inflated length.
	p.compHint = len(p.compBuf)
	dst := p.inflated[:0]
	if p.inflatedHint >= pool.MinMid && p.inflatedHint <= pool.MaxMid {
		p.inflatedRef = pool.GetMid(p.inflatedHint)
		dst = (*p.inflatedRef)[:0]
	}
	out, derr := pmd.PoolFor(p.cfg.FlateFactory).Decompress(dst, p.compBuf, capLimit)
	if p.compRef != nil {
		pool.PutMid(p.compRef)
		p.compRef = nil
		p.compBuf = nil
	}
	if derr != nil {
		if p.inflatedRef != nil {
			pool.PutMid(p.inflatedRef)
			p.inflatedRef = nil
		}
		if derr == pmd.ErrTooLarge {
			return int(take), &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
		}
		return int(take), &ProtocolError{Status: StatusProtocolError, Reason: "invalid compressed data"}
	}
	p.inflatedHint = len(out)
	if p.msgType == Text {
		p.utf8.Reset()
		if !p.utf8.Feed(out) || !p.utf8.Done() {
			if p.inflatedRef != nil {
				pool.PutMid(p.inflatedRef)
				p.inflatedRef = nil
			}
			return int(take), &ProtocolError{Status: StatusInvalidPayload, Reason: "invalid UTF-8 in text message"}
		}
	}
	mt := p.msgType
	p.endFrame()
	// Decompress may have outgrown the pooled buffer and returned a fresh
	// allocation. If out still backs the pooled buffer, keep the pool buffer
	// (cleared from p.inflated so it is held by ref until the sink is done);
	// otherwise the pooled buffer is unused and goes straight back to the pool.
	ref := p.inflatedRef
	p.inflatedRef = nil
	if ref != nil && cap(out) == cap(*ref) {
		*ref = out
		p.inflated = nil
	} else {
		if ref != nil {
			pool.PutMid(ref)
			ref = nil
		}
		p.inflated = out
	}
	p.endMessage()
	err := sink.Message(mt, out)
	// Return the pooled buffer only after the sink has consumed the data.
	if ref != nil {
		pool.PutMid(ref)
	}
	return int(take), err
}

// handleClose validates a close frame payload and returns a CloseError carrying
// the peer's code and reason. Checks run in a fixed order (payload length, then
// code validity, then reason UTF-8) so that a frame with multiple defects always
// reports the same first error, matching the pull-mode reader.
func (p *Parser) handleClose(payload []byte) error {
	code, reason, perr := frame.ParseClose(payload)
	if perr == frame.ErrClosePayloadLength {
		return protoErr("invalid close frame payload length")
	}
	if len(payload) >= 2 {
		if cc := int(binary.BigEndian.Uint16(payload[:2])); !frame.IsValidReceivedCloseCode(cc) {
			return protoErr("invalid close code")
		}
	}
	if perr == frame.ErrCloseReasonUTF8 {
		return protoErr("invalid UTF-8 in close reason")
	}
	return &CloseError{Code: Status(code), Reason: string(reason)}
}

// decompressCap is the maximum allowed inflated message size: the configured
// read limit, or a default cap when unlimited.
func (p *Parser) decompressCap() int {
	if p.cfg.ReadLimit > 0 {
		return int(p.cfg.ReadLimit)
	}
	return defaultMaxMessageSize
}

// endFrame clears per-frame state and resets the header accumulator so the next
// frame is read from scratch.
func (p *Parser) endFrame() {
	p.inFrame = false
	p.hdrLen = 0
	p.hdrNeed = 0
}

// presizeCap bounds eager exact-length pre-allocation of msgBuf in beginFrame.
const presizeCap = 64 << 10

// peakBufThreshold / compressedPeakBufThreshold are the capacities above which a
// reusable buffer is dropped rather than retained between messages.
const peakBufThreshold = 64 << 10

const compressedPeakBufThreshold = 128 << 10

// shrinkPeak resets b for reuse between messages, but drops (returns nil) a
// buffer that grew past peakBufThreshold so one outsized message does not pin a
// large allocation for the connection's lifetime.
func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

// shrinkPeakComp is shrinkPeak with the larger compressed-buffer threshold.
func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

// endMessage clears message-level state and recycles the per-message buffers,
// keeping moderately sized ones for reuse and dropping oversized ones.
func (p *Parser) endMessage() {
	p.msgType = 0
	p.compressed = false
	p.canAlias = false
	p.msgCount = 0
	p.msgBuf = shrinkPeak(p.msgBuf)
	p.compBuf = shrinkPeakComp(p.compBuf)
	p.inflated = shrinkPeak(p.inflated)
}

func protoErr(reason string) *ProtocolError {
	return &ProtocolError{Status: StatusProtocolError, Reason: reason}
}
