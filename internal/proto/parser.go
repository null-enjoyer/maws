package proto

import (
	"encoding/binary"
	"io"
	"math"
	"math/bits"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

// maskCopyThreshold is the chunk size at or above which fused frame.MaskCopy
// beats copy-then-in-place frame.Mask (below it two L1-hot passes win)
const maskCopyThreshold = 64 << 10

// maskInto copies src into dst while unmasking, picking the fused or two-pass
// strategy by chunk size. It returns the rolling key position for the next chunk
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

// Parser is the push-mode WebSocket frame parser, fed byte slices as they
// arrive. Decoding state persists across Parse calls, so one frame or message
// may span many invocations
type Parser struct {
	cfg Config

	// codec pool resolved once from cfg.FlateFactory, which is fixed for the
	// parser's life
	flatePool *pmd.Pool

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
	lent       bool  // msgBuf came from cfg.Lender
	msgCount   int64 // total payload bytes counted toward the read limit
	msgBuf     []byte
	compBuf    []byte
	inflated   []byte
	utf8       utf8x.Validator

	midRef   *[]byte // pooled mid buffer backing msgBuf, if any
	bigRef   *[]byte // pooled big buffer backing msgBuf, if any
	peakHint int     // largest message seen, presizes future reassembly buffers
	// lendQuota is the heap msgBuf capacity this parser would keep without
	// cfg.Lender, charged to the Lender's quota. It uses the heap tier's
	// power-of-two sizes, so it can exceed the private buffer by that rounding.
	// It never exceeds 64 KiB.
	lendQuota int

	compRef      *[]byte // pooled mid buffer backing compBuf, if any
	inflatedRef  *[]byte // pooled mid buffer backing inflated, if any
	inflatedHint int     // previous inflated size, presizes the output
	compHint     int     // previous compressed size, presizes compBuf

	ctlBuf [frame.MaxControlPayload]byte
	ctlLen int
}

// NewParser returns a push-mode Parser configured by cfg
func NewParser(cfg Config) *Parser {
	return &Parser{cfg: cfg, flatePool: pmd.PoolFor(cfg.FlateFactory)}
}

// Close releases retained buffers and makes further Parse calls fail.
// Call only after Parse and its callbacks have returned.
func (p *Parser) Close() {
	p.releaseMsgRefs()
	p.setLendQuota(0)
	p.releaseCompRef()
	if p.inflatedRef != nil {
		pool.PutMid(p.inflatedRef)
		p.inflatedRef = nil
	}
	p.msgBuf, p.compBuf, p.inflated = nil, nil, nil
	p.msgType, p.remaining = 0, 0
	p.inFrame = false
	if p.fatalErr == nil {
		p.fatalErr = io.ErrClosedPipe
	}
}

// InMessage reports whether the parser is partway through a (possibly
// fragmented) data message
func (p *Parser) InMessage() bool { return p.remaining > 0 || p.msgType != 0 }

// Parse consumes all of in, invoking sink for each completed message and control
// frame, and returns the count consumed. Partial header/frame state is retained
// internally so the caller never re-presents a tail. A non-nil error is fatal and
// latches: every later Parse returns it without consuming input
func (p *Parser) Parse(in []byte, sink Sink) (int, error) {
	if p.fatalErr != nil {
		return 0, p.fatalErr
	}
	consumed, err := p.parse(in, sink)
	if err != nil {
		p.fatalErr = err
		// A fatal error ends the connection, so return any pooled reassembly buffer
		// still held. releaseMsgRefs/releaseCompRef nil their fields, so a
		// double-release is a safe no-op
		p.releaseMsgRefs()
		p.releaseCompRef()
	}
	return consumed, err
}

func (p *Parser) parse(in []byte, sink Sink) (int, error) {
	i := 0
	for i < len(in) {
		if !p.inFrame {
			// Fast path: the whole header is in this input, decode straight from in
			// without accumulating into p.hdr. On-error consumed counts mirror the slow path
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
				// Slow path: header straddles reads. The 2-byte fixed header's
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
		// Dispatch the frame body by class. A consumer leaves inFrame set when the
		// input ran out mid-frame, so yield and await the next read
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
// length is known: RSV bits, opcode, control-frame and continuation ordering,
// and the client/server mask rule
func (p *Parser) validateFixedHeader(b0, b1 byte) error {
	op := frame.Opcode(b0 & 0x0f)

	// RSV1 (deflate) is valid only on a message's first data frame (msgType == 0)
	// when deflate was negotiated. RSV2/RSV3 are never valid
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

// beginFrame decodes the header into per-frame state and, for a data message's
// first frame, initializes message-level state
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
	// A continuation frame extends the in-flight message. A data frame starts a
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
	// Reject before allocating, using the independent wire budget for compression
	limit := p.cfg.ReadLimit
	if p.compressed {
		limit = p.cfg.CompressedReadLimit
	}
	if limit > 0 && p.msgCount > limit {
		return &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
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
			(p.cfg.CompressedReadLimit <= 0 || int64(nextPow2(size)) <= p.cfg.CompressedReadLimit) {
			p.compRef = pool.GetMid(size)
			p.compBuf = (*p.compRef)[:0]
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
	// buffered, so deliver the payload as an alias. UTF-8 is validated fully up
	// front since the buffer is not retained after the sink returns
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
	if take == 0 && p.remaining > 0 {
		return 0, nil
	}

	// Frame split across reads (or a message already buffered): coalesce
	if p.canAlias && int64(cap(p.msgBuf)) < p.remaining && p.remaining <= presizeCap {
		if l := p.cfg.Lender; l != nil {
			// Round to the heap tier's power-of-two classes so free buffers
			// are interchangeable across sizes
			n := max(nextPow2(int(p.remaining)), 512)
			if limit := satReadLimit(p.cfg.ReadLimit); limit > 0 && n > limit {
				n = limit
			}
			p.releaseMsgRefs()
			p.setLendQuota(max(p.lendQuota, n))
			p.msgBuf = l.get(n, p.lendQuota)
			p.lent = true
		} else {
			p.msgBuf = make([]byte, 0, p.remaining)
		}
	}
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
	// A lent buffer's loan ends before the sink runs, so a handler panic
	// cannot leave it accounted as lent. It is offered back afterwards.
	lent := p.lent
	if lent {
		p.msgBuf = nil
		p.lent = false
		p.cfg.Lender.release(data)
	}
	p.endFrame()
	// Record sizes above the heap-retain threshold so the next pooled reassembly
	// can be presized in one shot
	if len(data) > peakBufThreshold {
		p.peakHint = len(data)
	}
	// A pooled buffer is returned only after the sink consumes the data it backs,
	// so capture the refs and nil the fields before the synchronous sink call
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
	if lent {
		p.cfg.Lender.keep(data)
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
// prefix. It predicts the final capacity (target) from peakHint and, when FIN is
// known, the exact length, then routes to one of three tiers:
//
//   - target <= peakBufThreshold (64 KiB): heap, powers of two floored at 512,
//     borrowed from cfg.Lender when set, otherwise retained by shrinkPeak
//   - target <= pool.MaxMid (2 MiB): mid pool, tracked in p.midRef
//   - target > pool.MaxMid: big pool, tracked in p.bigRef
//
// On a regrow the old pooled buffer is returned to its tier (releaseMsgRefs),
// including across the mid->big boundary. A pool class that exceeds a positive
// read limit falls back to an exact unpooled allocation.
func (p *Parser) growMsgBuf(start, need int) {
	target := need
	if p.peakHint > target {
		target = p.peakHint
	}
	if p.fin {
		if bound := satAddRemaining(start, p.remaining); bound < target {
			target = bound
		}
	}
	if target < need {
		target = need
	}
	limit := satReadLimit(p.cfg.ReadLimit)
	if limit > 0 && target > limit {
		target = limit
	}

	if target <= peakBufThreshold {
		// Heap tier: lent, or retained by shrinkPeak
		newcap := nextPow2(target)
		if newcap < 512 {
			newcap = 512
		}
		if newcap < need {
			newcap = need
		}
		if limit > 0 && newcap > limit {
			newcap = limit
		}
		if l := p.cfg.Lender; l != nil {
			p.setLendQuota(max(p.lendQuota, newcap))
			grown := l.get(newcap, p.lendQuota)[:start]
			copy(grown, p.msgBuf)
			p.releaseMsgRefs()
			p.msgBuf = grown
			p.lent = true
			return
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
		if limit > 0 && (target > limit || nextPow2(target) > limit) {
			p.growMsgBufExact(start, limit)
			return
		}
		nb := pool.GetMid(target)
		copy((*nb)[:start], p.msgBuf[:start])
		p.releaseMsgRefs()
		p.setLendQuota(0)
		p.midRef = nb
		p.msgBuf = (*nb)[:start]
		return
	}

	// Big tier: 8x headroom for the first big message (before peakHint records its
	// size), re-clamped to the exact final length when FIN is known
	if current := cap(p.msgBuf); current > target/8 {
		if current > math.MaxInt/8 {
			target = math.MaxInt
		} else {
			target = current * 8
		}
		if p.fin {
			if bound := satAddRemaining(start, p.remaining); bound < target {
				target = bound
			}
		}
		if target < need {
			target = need
		}
	}
	if limit > 0 && target > limit {
		target = limit
	}
	if limit > 0 && target <= pool.MaxBig && nextPow2(target) > limit {
		p.growMsgBufExact(start, limit)
		return
	}
	nb := pool.GetBig(target)
	copy((*nb)[:start], p.msgBuf[:start])
	p.releaseMsgRefs()
	p.setLendQuota(0)
	p.bigRef = nb
	p.msgBuf = (*nb)[:start]
}

func (p *Parser) growMsgBufExact(start, capacity int) {
	grown := make([]byte, start, capacity)
	copy(grown, p.msgBuf[:start])
	p.releaseMsgRefs()
	p.setLendQuota(0)
	p.msgBuf = grown
}

func satAddRemaining(start int, remaining int64) int {
	if remaining > int64(math.MaxInt-start) {
		return math.MaxInt
	}
	return start + int(remaining)
}

// releaseMsgRefs returns whichever lent or pooled buffer backs msgBuf (at most
// one is ever set) and clears the field
func (p *Parser) releaseMsgRefs() {
	if p.lent {
		p.cfg.Lender.put(p.msgBuf)
		p.msgBuf = nil
		p.lent = false
	}
	if p.midRef != nil {
		pool.PutMid(p.midRef)
		p.midRef = nil
	}
	if p.bigRef != nil {
		pool.PutBig(p.bigRef)
		p.bigRef = nil
	}
}

// setLendQuota charges n bytes of would-be per-parser retention to cfg.Lender
func (p *Parser) setLendQuota(n int) {
	if l := p.cfg.Lender; l != nil && n != p.lendQuota {
		l.adjust(n - p.lendQuota)
		p.lendQuota = n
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
	start := len(p.compBuf)
	if take > int64(math.MaxInt-start) {
		return 0, &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
	}
	need := start + int(take)
	limit := satReadLimit(p.cfg.CompressedReadLimit)
	if limit > 0 && need > limit {
		return 0, &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
	}
	if need > cap(p.compBuf) {
		capacity := nextPow2(need)
		if capacity < need {
			capacity = math.MaxInt
		}
		if capacity < 512 {
			capacity = 512
		}
		if limit > 0 && capacity > limit {
			capacity = limit
		}
		grown := make([]byte, start, capacity)
		copy(grown, p.compBuf)
		p.releaseCompRef()
		p.compBuf = grown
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
	if size := midInflateSize(p.inflatedHint, p.decompressCap()); size > 0 {
		p.inflatedRef = pool.GetMid(size)
		dst = (*p.inflatedRef)[:0]
	}
	out, derr := p.flatePool.Decompress(dst, p.compBuf, p.decompressCap())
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
	// sink is done, otherwise return the unused pooled buffer immediately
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

// midInflateSize returns the mid-pool request for an inflate output hint, or 0.
// Hints above the heap retention threshold are floored to MinMid so that sizes
// shrinkPeak would drop still reuse a pooled buffer. The floored request must fit
// the limit.
func midInflateSize(hint, limit int) int {
	if hint <= peakBufThreshold || hint > pool.MaxMid {
		return 0
	}
	size := max(hint, pool.MinMid)
	if limit > 0 && size > limit {
		return 0
	}
	return size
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
// int max instead of truncating. On a 32-bit build int(limit) would wrap a limit
// above int max to <= 0, reading as unlimited and disabling the decompressed-size
// ceiling, so saturating keeps a deflate bomb caught. A non-positive limit maps to
// 0 (unlimited)
func satReadLimit(limit int64) int {
	if limit <= 0 {
		return 0
	}
	if limit > math.MaxInt {
		return math.MaxInt
	}
	return int(limit)
}

// endFrame clears per-frame state and resets the header accumulator
func (p *Parser) endFrame() {
	p.inFrame = false
	p.remaining = 0
	p.hdrLen = 0
	p.hdrNeed = 0
}

// presizeCap bounds exact-length reservation on the first partial frame body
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
