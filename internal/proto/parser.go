package proto

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

// maskCopyThreshold is the chunk size at or above which fused frame.MaskCopy
// beats copy-then-in-place-frame.Mask: below it the copy is a memmove and the
// mask pass re-reads L1-hot data (two passes win); above it the second pass
// costs a cache round-trip (2.6x at 2 MiB - see internal/frame benchmarks)
const maskCopyThreshold = 64 << 10

// maskInto copies src into dst (exactly len(src) bytes) while unmasking, picking
// the fused or two-pass strategy by chunk size. It returns the rolling key
// position for the next chunk, like frame.Mask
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
// persists on the Parser between calls, so one logical frame or message may span
// many Parse invocations
type Parser struct {
	cfg Config

	// fatalErr latches the first protocol or close violation so a later Parse
	// cannot resync, matching the stuck-fatal pull reader
	fatalErr error

	// hdrNeed is the total header size, learned once the first 2 bytes are in
	hdr     [frame.MaxHeaderSize]byte
	hdrLen  int
	hdrNeed int

	// Current frame state, valid while inFrame
	inFrame   bool
	remaining int64 // payload bytes of the current frame not yet consumed
	masked    bool
	maskKey   [4]byte
	maskPos   int // rolling mask offset across split reads of one frame
	opcode    frame.Opcode
	fin       bool

	// Current message (data) state, spanning continuation frames
	msgType    MessageType
	compressed bool
	canAlias   bool  // current frame is eligible for the zero-copy fast path
	msgCount   int64 // total payload bytes counted toward the read limit
	msgBuf     []byte
	compBuf    []byte
	inflated   []byte
	utf8       utf8x.Validator

	midRef   *[]byte // pooled mid buffer backing msgBuf, if any
	bigRef   *[]byte // pooled big buffer backing msgBuf, if any
	peakHint int     // largest message seen, presizes future reassembly buffers

	compRef      *[]byte // pooled mid buffer backing compBuf, if any
	inflatedRef  *[]byte // pooled mid buffer backing inflated, if any
	inflatedHint int     // previous inflated size, presizes the output
	compHint     int     // previous compressed size, presizes compBuf

	ctlBuf [frame.MaxControlPayload]byte
	ctlLen int
}

// NewParser returns a push-mode Parser configured by cfg
func NewParser(cfg Config) *Parser { return &Parser{cfg: cfg} }

// InMessage reports whether the parser is partway through a (possibly
// fragmented) data message
func (p *Parser) InMessage() bool { return p.remaining > 0 || p.msgType != 0 }

// Parse consumes bytes from in, invoking sink for each completed message and
// control frame, and returns the count consumed. On success it always consumes
// all of in and retains any partial header or frame state internally, so the
// caller feeds fresh bytes on the next read and never re-presents a tail. A
// non-nil error is fatal for the connection and latches: every later Parse
// returns that same error without consuming input
func (p *Parser) Parse(in []byte, sink Sink) (int, error) {
	if p.fatalErr != nil {
		return 0, p.fatalErr
	}
	consumed, err := p.parse(in, sink)
	if err != nil {
		p.fatalErr = err
		// A fatal error ends the connection: no in-flight message will ever
		// complete, so return any pooled reassembly buffer it still holds instead
		// of leaking it. This is the single release point for every fatal path
		// (header validation, UTF-8 rejects, a close mid-fragment); releaseMsgRefs
		// and releaseCompRef nil their fields, so a path that already released
		// (consumeCompressed, the sink-error tail) is a safe no-op here
		p.releaseMsgRefs()
		p.releaseCompRef()
	}
	return consumed, err
}

func (p *Parser) parse(in []byte, sink Sink) (int, error) {
	i := 0
	for i < len(in) {
		if !p.inFrame {
			// Fast path: the complete header is already in this input, so decode
			// it straight from in without accumulating into p.hdr. Frames rarely
			// straddle reads, so this per-frame cost matters for small-message
			// throughput. On-error consumed counts mirror the slow path
			if p.hdrLen == 0 && len(in)-i >= frame.MinHeaderSize {
				if need := frame.HeaderSize(in[i], in[i+1]); len(in)-i >= need {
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
				// Slow path: a header straddling reads. The 2-byte fixed header's
				// length/mask bits determine how many further bytes are needed
				for p.hdrLen < 2 && i < len(in) {
					p.hdr[p.hdrLen] = in[i]
					p.hdrLen++
					i++
				}
				if p.hdrLen < 2 {
					return i, nil
				}
				// Validate before buffering the variable-length tail so a malformed
				// frame is rejected without reading its (possibly huge) length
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
		// Dispatch the frame body by class. A consumer leaves inFrame set when
		// the input ran out mid-frame; yield and await the next read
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

// validateFixedHeader checks the two fixed header bytes before the full header
// length is known: RSV bits, opcode legality, control-frame constraints,
// continuation ordering, and the client/server mask rule
func (p *Parser) validateFixedHeader(b0, b1 byte) error {
	op := frame.Opcode(b0 & 0x0f)

	// RSV1 (deflate) is valid only on a message's first data frame (msgType == 0)
	// when deflate was negotiated; RSV2/RSV3 never valid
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

// beginFrame decodes the complete header bytes into per-frame state and, for the
// first frame of a data message, initializes message-level state: type,
// compression flag, UTF-8 validator, output buffers, and read-limit counter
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
	// fresh one and resets all message-level state
	if h.Opcode == frame.OpContinuation {
		if h.Length > math.MaxInt64-p.msgCount {
			// Pooled buffers held by earlier frames of this message are released
			// centrally when Parse latches the fatal error
			return &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
		}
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
		// A single unfragmented, uncompressed frame can alias the caller's buffer
		// (see consumeData)
		p.canAlias = h.FIN && !p.compressed
	}
	// Reject an over-limit message before presizing any reassembly buffer, so the
	// push reader refuses without allocating like the pull reader. The limit bounds
	// the decompressed message: an uncompressed message is rejected at exactly the
	// limit, while a compressed message's msgCount is the still-compressed wire size
	// and is bounded by deflateWireBound (incompressible stored-block expansion), so
	// an at-limit incompressible message is not rejected on wire size alone. Pooled
	// buffers held by a fragmented message are released centrally when Parse latches
	// the fatal error
	if p.cfg.ReadLimit > 0 {
		bound := p.cfg.ReadLimit
		if p.compressed {
			bound = deflateWireBound(p.cfg.ReadLimit)
		}
		if p.msgCount > bound {
			return &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
		}
	}
	if h.Opcode != frame.OpContinuation {
		// compBuf size hint: exact frame length when unfragmented, else the
		// previous message's compressed size (this total is not yet known)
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
		// Pre-grow msgBuf to the exact length as a fallback for when the frame
		// arrives split across reads and disables aliasing
		if p.canAlias && int64(cap(p.msgBuf)) < h.Length && h.Length <= presizeCap {
			p.msgBuf = make([]byte, 0, h.Length)
		}
	}
	return nil
}

// consumeControl accumulates a control frame's payload into ctlBuf, then unmasks
// it in one pass and dispatches ping/pong/close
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

// consumeData handles uncompressed data frames, taking the zero-copy alias path
// when possible and otherwise coalescing into msgBuf, validating UTF-8
// incrementally for text messages
func (p *Parser) consumeData(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}

	// Zero-copy fast path: a whole unfragmented frame is present and nothing is
	// buffered, so deliver the payload as an alias. UTF-8 must be validated fully
	// up front since the buffer is not retained after the sink returns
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

	// Frame split across reads (or a message already buffered): coalesce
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
	// Record sizes above the heap-retain threshold so the next pooled reassembly
	// can be presized in one shot
	if len(data) > peakBufThreshold {
		p.peakHint = len(data)
	}
	// A pooled buffer is returned only after the sink consumes the data it backs;
	// capture the refs and nil the fields before the synchronous sink call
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

// nextPow2 returns the smallest power of two >= n (and 1 for n <= 1)
func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

// growMsgBuf enlarges msgBuf to hold need bytes, preserving the start-byte
// prefix. It predicts this message's final capacity (target) from peakHint and,
// when FIN is known, the exact length, then routes to one of three tiers:
//
//   - target <= peakBufThreshold (64 KiB): heap, powers of two floored at 512
//     These buffers are retained by shrinkPeak, so they must not be pooled
//     Routing by predicted size keeps a small message on the retained heap
//     buffer even after a prior large message raised peakHint
//   - target <= pool.MaxMid (2 MiB): mid pool, tracked in p.midRef. Predicting
//     from peakHint lets the first grow of a steady same-size message jump
//     straight to the full pooled buffer, so repeated messages reuse it at ~0
//     allocations instead of climbing the heap-doubling ladder
//   - target > pool.MaxMid: big pool, tracked in p.bigRef
//
// On a regrow the prefix is copied over and the old pooled buffer returned to
// its tier (releaseMsgRefs), including across the mid->big boundary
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
		// Heap tier: retained by shrinkPeak, so never pooled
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
		// Mid tier: floor to MinMid so the (64 KiB, 128 KiB) sub-band still gets
		// pooled headroom. GetMid rounds up to a power-of-two class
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

	// Big tier: 8x headroom for the first big message (before peakHint records
	// its size); re-clamp to the exact final length when FIN is known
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

// releaseMsgRefs returns whichever pooled buffer backs msgBuf (at most one of
// mid/big is ever set) to its tier and clears the field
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

// releaseCompRef returns the pooled buffer backing compBuf, if any, to the mid
// pool and clears the fields, matching the inline release in consumeCompressed
func (p *Parser) releaseCompRef() {
	if p.compRef != nil {
		pool.PutMid(p.compRef)
		p.compRef = nil
		p.compBuf = nil
	}
}

// consumeCompressed coalesces a (possibly fragmented) deflate message into
// compBuf, then inflates it once FIN arrives. Compressed and inflated buffers
// are drawn from the mid pool when in range, presized from prior-message hints
func (p *Parser) consumeCompressed(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}
	// Bound buffered compressed input by the deflate wire bound, not the raw cap:
	// incompressible data (deflate stored blocks) runs just above the decompressed
	// cap. The decompressed size stays capped by capLimit at the Decompress call
	capLimit := p.decompressCap()
	if capLimit > 0 && int64(len(p.compBuf)) > deflateWireBound(int64(capLimit)) {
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
		// append semantics: a pooled compBuf keeps backing the slice until its
		// capacity is genuinely exceeded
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
	// FIN reached: inflate in one shot, seeding output from a pooled buffer sized
	// by the previous message's inflated length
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
	// allocation. If out still backs the pooled buffer, hold it by ref until the
	// sink is done; otherwise return the unused pooled buffer immediately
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
	if ref != nil {
		pool.PutMid(ref)
	}
	return int(take), err
}

// handleClose validates a close frame payload and returns a CloseError with the
// peer's code and reason. Checks run in a fixed order (length, code, reason
// UTF-8) so a frame with multiple defects reports the same first error as the
// pull-mode reader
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
// read limit, or 0 (unlimited) when the limit is disabled
func (p *Parser) decompressCap() int {
	return satReadLimit(p.cfg.ReadLimit)
}

// satReadLimit narrows an int64 read limit to int, saturating at the platform
// int max instead of truncating. On a 32-bit build int(limit) wraps a limit
// above the int max to a negative or zero value, which reads as "unlimited" to
// the > 0 guards and disables the decompressed-size ceiling; saturating keeps
// the ceiling enabled so a deflate bomb is still caught. A non-positive limit
// maps to 0 (unlimited), matching the callers that treat 0 as no cap
func satReadLimit(limit int64) int {
	if limit <= 0 {
		return 0
	}
	if limit > math.MaxInt {
		return math.MaxInt
	}
	return int(limit)
}

// deflateWireBound returns an upper bound on the compressed wire size of a
// permessage-deflate message whose decompressed size is at most limit. deflate
// falls back to stored blocks on incompressible input, adding at most 5 bytes of
// framing per 65535-byte block (~limit/13107); limit/8192 + 64 covers that
// expansion conservatively, so an at-limit incompressible message passes the
// compressed-size DoS guard while a genuinely oversized compressed input is still
// rejected. The decompressed size is separately capped by decompressCap. It
// mirrors the pull reader's deflateWireBound so both runtimes reject identically
func deflateWireBound(limit int64) int64 {
	over := limit/8192 + 64
	if over > math.MaxInt64-limit {
		return math.MaxInt64
	}
	return limit + over
}

// endFrame clears per-frame state and resets the header accumulator
func (p *Parser) endFrame() {
	p.inFrame = false
	p.remaining = 0
	p.hdrLen = 0
	p.hdrNeed = 0
}

// presizeCap bounds eager exact-length pre-allocation of msgBuf in beginFrame
const presizeCap = 64 << 10

// peakBufThreshold / compressedPeakBufThreshold are the capacities above which a
// reusable buffer is dropped rather than retained between messages
const peakBufThreshold = 64 << 10

const compressedPeakBufThreshold = 128 << 10

// shrinkPeak resets b for reuse, but drops (returns nil) a buffer grown past
// peakBufThreshold so one outsized message does not pin a large allocation for
// the connection's lifetime
func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

// shrinkPeakComp is shrinkPeak with the larger compressed-buffer threshold
func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

// endMessage clears message-level state and recycles the per-message buffers,
// keeping moderately sized ones for reuse and dropping oversized ones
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
