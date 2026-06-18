package proto

import (
	"encoding/binary"
	"math/bits"

	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/pmd"
	"github.com/nickeodash/maws/internal/pool"
	"github.com/nickeodash/maws/internal/utf8x"
)

// Fixed-header wire bits (RFC 6455 §5.2), mirrored from read.go so the fail-fast
// validation can run on the first two header bytes before the full header is
// accumulated.
const (
	finBit   byte = 0x80 // byte 0: FIN
	maskBit  byte = 0x80 // byte 1: payload is masked
	len7Bits byte = 0x7f // byte 1: 7-bit length / extended-length marker
)

// Parser holds the per-connection push-parse state. It is owned by a single
// goroutine (the event loop slot driving it) and is not safe for concurrent use.
// Construct it with NewParser.
type Parser struct {
	cfg Config

	// --- header accumulation (a frame header split across Parse calls) ---
	hdr     [frame.MaxHeaderSize]byte
	hdrLen  int // header bytes accumulated so far (0 = between frames)
	hdrNeed int // total header size once byte 1 is known (0 = not yet computed)

	// --- current frame cursor (valid once the header is decoded) ---
	inFrame   bool         // a frame header has been decoded; payload is being consumed
	remaining int64        // unconsumed payload bytes of the current frame
	masked    bool         // current frame is masked
	maskKey   [4]byte      // current frame's masking key
	maskPos   int          // mask-key offset, threaded across partial reads of this frame
	opcode    frame.Opcode // current frame's opcode
	fin       bool         // current frame carries FIN

	// --- message reassembly state (a message spans one or more data frames) ---
	msgType    MessageType     // Text/Binary in progress; 0 = no message
	compressed bool            // current message is permessage-deflate (RSV1 on first frame)
	canAlias   bool            // current message is a single uncompressed data frame -> alias input
	msgCount   int64           // total payload bytes of the current message (vs ReadLimit)
	msgBuf     []byte          // reassembly buffer for multi-frame uncompressed messages
	compBuf    []byte          // accumulation buffer for a compressed message's raw body
	inflated   []byte          // reused decompression-output buffer
	utf8       utf8x.Validator // incremental UTF-8 validation of text payloads

	// --- huge-message reassembly (Phase 3) ---
	// bigRef owns the current reassembly buffer when it was drawn from the shared
	// big-buffer free-list (pool.GetBig); nil for small/aliased/compressed
	// messages. It is returned to the free-list (pool.PutBig) ONLY after
	// sink.Message returns, so an in-flight inline echo write can never read a
	// buffer that has been recycled.
	bigRef *[]byte
	// peakHint remembers the realized size of the last LARGE (> bigEngageThreshold)
	// uncompressed message so the next one reaches its final size in a single grow
	// (a warm streaming connection skips the geometric ramp). It is a plain int —
	// 8 bytes, not amplifiable memory — so per-connection retention stays at zero
	// big bytes (the big buffers live only in the shared, budget-capped free-list).
	peakHint int

	// --- mid-band deflate buffer pooling (internal/pool midpool) ---
	// compRef owns the pooled compBuf backing when the compressed body was
	// pre-sized straight from the mid pool (pool.GetMid in beginFrame); nil
	// otherwise. It is returned (pool.PutMid) the instant Decompress consumes
	// compBuf, BEFORE delivery (compBuf is never aliased downstream).
	compRef *[]byte
	// inflatedRef owns the pooled inflated backing handed to Decompress as the
	// destination; nil when inflated is unpooled. Because `inflated` is delivered
	// to sink.Message AFTER endMessage (the ordering hazard), it is detached then
	// returned (pool.PutMid) ONLY after sink.Message returns — mirroring bigRef.
	inflatedRef *[]byte
	// inflatedHint remembers the last realized decompressed length so the next
	// echo of the same size pre-sizes inflated exactly and Decompress never ramps
	// in steady state. A plain int (8 bytes, not amplifiable) — mirrors peakHint;
	// per-conn retention of decompressed bytes stays zero.
	inflatedHint int
	// compHint remembers the last realized COMPRESSED body length so a FRAGMENTED
	// compressed message (whose first frame's declared length is only the first
	// fragment, useless for sizing) can pre-size compBuf from the mid pool in one
	// shot instead of riding the per-message append ramp. Mirrors inflatedHint: a
	// plain int (8 bytes, not amplifiable); the pooled compBuf itself lives only in
	// the shared budget-capped free-list, so per-conn retention stays zero.
	compHint int

	// --- control-frame payload accumulation (payload <=125) ---
	ctlBuf [frame.MaxControlPayload]byte
	ctlLen int
}

// NewParser returns a Parser configured for one connection.
func NewParser(cfg Config) *Parser { return &Parser{cfg: cfg} }

// InMessage reports whether a data message is still mid-flight after the last
// Parse call: either a frame's payload is partially consumed (remaining > 0) or a
// multi-frame message is mid-reassembly awaiting its continuation/FIN frames
// (msgType != 0 — set on the first data frame, cleared by endMessage on FIN). It
// is a PURE read-only accessor: it mutates nothing and changes no protocol
// behavior. The engine's read path uses it to detect a large message still
// arriving (a 64 KiB WebSocket message is fragmented by the peer into many small
// frames spread across TCP segments) so it can coalesce the trailing segments
// into one wakeup instead of one epoll round-trip per segment (see
// engine_linux.go onReadable).
func (p *Parser) InMessage() bool { return p.remaining > 0 || p.msgType != 0 }

// Parse consumes as many COMPLETE frames as possible from in, invoking sink
// callbacks per completed event, and BUFFERS any trailing partial frame for the
// next call. On success it consumes the ENTIRE input (consumed == len(in)); the
// caller feeds the next chunk by calling Parse again — it never re-feeds a tail.
//
// It returns a *ProtocolError (send its Status as a Close, then close) on a
// framing/UTF-8/limit violation, a *CloseError on a clean peer close (echo +
// close), or any error a sink callback returned. On any error consumed marks
// where parsing stopped. See the package docs for the zero-copy aliasing and
// in-place-unmask contracts.
func (p *Parser) Parse(in []byte, sink Sink) (consumed int, err error) {
	i := 0
	for i < len(in) {
		if !p.inFrame {
			// --- HEADER PHASE: accumulate the frame header across calls. ---
			for p.hdrLen < 2 && i < len(in) {
				p.hdr[p.hdrLen] = in[i]
				p.hdrLen++
				i++
			}
			if p.hdrLen < 2 {
				return i, nil // need at least the 2 fixed bytes
			}
			if p.hdrNeed == 0 {
				// Just reached the 2 fixed bytes: validate everything derivable
				// from them (fail-fast, before the rest of the header), exactly as
				// advanceFrame does, then learn the full header size.
				if e := p.validateFixedHeader(); e != nil {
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
				return i, nil // header still incomplete
			}
			if e := p.beginFrame(); e != nil {
				return i, e
			}
			// Fall through to the payload phase in this same iteration: a
			// zero-length frame (e.g. an empty data frame, or a no-status close)
			// must be finalized now, even when no payload bytes remain in `in`
			// (otherwise the loop's `i < len(in)` guard would exit first and the
			// empty frame would never be delivered).
		}

		// --- PAYLOAD PHASE ---
		avail := int64(len(in) - i)
		if p.opcode.IsControl() {
			n, e := p.consumeControl(in[i:], sink)
			i += n
			if e != nil {
				return i, e
			}
			if p.inFrame {
				return i, nil // control payload still incomplete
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
				return i, nil // compressed frame payload still incomplete
			}
			continue
		}
		n, e := p.consumeData(in[i:], avail, sink)
		i += n
		if e != nil {
			return i, e
		}
		if p.inFrame {
			return i, nil // data frame payload still incomplete
		}
	}
	return i, nil
}

// validateFixedHeader runs the fixed-2-byte-header checks from advanceFrame, in
// the same order (RSV policy, opcode class, masking direction), so a frame whose
// fixed header is already a violation fails fast with the same close code. It
// uses the message state as it stands BEFORE this frame.
func (p *Parser) validateFixedHeader() error {
	b0, b1 := p.hdr[0], p.hdr[1]
	op := frame.Opcode(b0 & 0x0f)

	// RSV1 is legal only on the first frame of a data message with negotiated
	// compression; RSV2/RSV3 are never legal.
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
	default: // OpText / OpBinary: a new data message
		if p.msgType != 0 {
			return protoErr("expected continuation frame")
		}
	}
	// Masking direction (RFC 6455 §5.1).
	if masked != p.cfg.IsServer {
		if p.cfg.IsServer {
			return protoErr("unmasked frame from client")
		}
		return protoErr("masked frame from server")
	}
	return nil
}

// beginFrame decodes the now-complete header, sets up the frame cursor and the
// message-reassembly transition, and enforces the read limit — mirroring the
// data-frame half of advanceFrame. The continuation-vs-new-message and fixed
// validations already ran in validateFixedHeader.
func (p *Parser) beginFrame() error {
	h, _, err := frame.DecodeHeader(p.hdr[:p.hdrNeed])
	if err != nil {
		// The fixed-header violations are already handled; what remains is a
		// length-encoding violation (non-minimal length, or 64-bit high bit).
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
	// Data frame: update message/read-limit state.
	if h.Opcode == frame.OpContinuation {
		p.msgCount += h.Length
	} else {
		p.msgCount = h.Length
		// First frame's RSV1 marks the whole message compressed (validated by
		// validateFixedHeader: h.RSV1 here implies negotiated + first data frame).
		p.compressed = h.RSV1
		if h.Opcode == frame.OpText {
			p.msgType = Text
			p.utf8.Reset()
		} else {
			p.msgType = Binary
		}
		p.msgBuf = p.msgBuf[:0]
		p.compBuf = p.compBuf[:0]
		// Pre-size the compressed accumulation buffer from the mid pool. Single FIN
		// frame: the declared length is exact. FRAGMENTED (first frame FIN=0): the
		// frame length is only this fragment, so size from the per-conn compHint (the
		// prior identical-size message's realized compressed length) — without this,
		// real clients that fragment (gorilla's 4KB writes → ~33 frames/128KiB) never
		// pre-size and pay the ~11× TCP-read append ramp (the dominant 128KiB/random
		// alloc cost). Pre-sizing kills BOTH compBuf's per-message threshold-release
		// AND that ramp (the append in consumeCompressed then never grows).
		//
		// Gate >= MinMid keeps the won <=64KiB band on the per-conn append path (a
		// <=64KiB body's compressed length, and hence its compHint, is < MinMid). The
		// ReadLimit gate keeps this reject-before-allocate: the pool is consulted ONLY
		// for a size the server would actually accept (<= ReadLimit), so a declared
		// length over the limit allocates nothing and is rejected at the ReadLimit
		// check that follows — no GetMid, hence no compRef to leak. With the gate in
		// place the pooled compBuf pins at most min(ReadLimit, MaxMid=2MiB) per
		// actively-receiving connection — bounded, operator-controllable, returned
		// (PutMid) the instant Decompress consumes it, so an idle conn pins zero.
		// Invariant: compRef is nil here — the prior message's consumeCompressed
		// returned it before this new message's first frame begins, and only the
		// first frame Gets one (this is the NEW-MESSAGE branch, not the continuation
		// branch), so a continuation frame never re-Gets/overwrites compRef. A
		// stale-SMALL compHint (prior msg smaller than current) is SAFE: append grows
		// compBuf past the pooled cap to a new backing; Decompress reads the grown
		// buffer; the unconditional PutMid(compRef) returns the ORIGINAL (now
		// unreferenced) mid buffer; the grown backing drops to GC; compHint
		// self-corrects to the realized size next message.
		var size int
		if h.FIN {
			// Narrow h.Length (int64) to int only after bounding it by MaxMid, so a
			// 32-bit GOARCH cannot truncate a hostile >2^31 single-frame length into
			// the [MinMid,MaxMid] window: an over-MaxMid length leaves size==0, which
			// fails the size>=MinMid gate just as the untruncated value failed
			// size<=MaxMid. Byte-identical on amd64, where int==int64 never truncates.
			if h.Length <= int64(pool.MaxMid) {
				size = int(h.Length)
			}
		} else {
			size = p.compHint // fragmented: already an int, no truncation risk.
		}
		if p.compressed && size >= pool.MinMid && size <= pool.MaxMid &&
			(p.cfg.ReadLimit <= 0 || int64(size) <= p.cfg.ReadLimit) {
			p.compRef = pool.GetMid(size)
			p.compBuf = (*p.compRef)[:0]
		}
		// A single-frame uncompressed data message can be delivered by aliasing
		// the input (no reassembly copy). Multi-frame (FIN=0) or compressed
		// messages cannot.
		p.canAlias = h.FIN && !p.compressed
		// Single complete uncompressed data frame: pre-reserve the reassembly
		// buffer ONCE from the declared length, bounded by presizeCap so a hostile
		// 14-byte header cannot force a huge up-front alloc (the rest is committed
		// geometrically as bytes arrive). Only when the existing buffer is too small,
		// so the steady-state small path never reallocates. The zero-copy alias fast
		// path still applies (this leaves len==0), so a frame whose whole payload
		// arrives in one chunk pays nothing; only a chunked single frame uses it.
		if p.canAlias && int64(cap(p.msgBuf)) < h.Length && h.Length <= presizeCap {
			p.msgBuf = make([]byte, 0, h.Length)
		}
	}
	if p.cfg.ReadLimit > 0 && p.msgCount > p.cfg.ReadLimit {
		return &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
	}
	return nil
}

// consumeControl accumulates the current control frame's payload from src into
// ctlBuf, and once complete unmasks it and acts: ping -> Sink.Control(Ping),
// pong -> Sink.Control(Pong), close -> *CloseError or *ProtocolError. It returns
// the bytes consumed from src; p.inFrame stays true while the payload is still
// incomplete.
func (p *Parser) consumeControl(src []byte, sink Sink) (int, error) {
	take := int64(len(src))
	if take > p.remaining {
		take = p.remaining
	}
	copy(p.ctlBuf[p.ctlLen:], src[:int(take)])
	p.ctlLen += int(take)
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil // payload incomplete
	}
	payload := p.ctlBuf[:p.ctlLen]
	if p.masked {
		// Whole control payload masked once from offset 0 (equivalent to masking
		// the contiguous payload, even when it arrived split).
		frame.Mask(p.maskKey, 0, payload)
	}
	op := p.opcode
	p.endFrame()
	switch op {
	case frame.OpPing:
		return int(take), sink.Control(Ping, payload)
	case frame.OpPong:
		return int(take), sink.Control(Pong, payload)
	default: // frame.OpClose
		return int(take), p.handleClose(payload)
	}
}

// consumeData consumes uncompressed data-frame payload from src. A single-frame
// uncompressed message whose whole payload is present is delivered by aliasing
// src (unmasked in place); otherwise the payload is buffered into msgBuf and the
// message is delivered when its FIN frame completes. UTF-8 is validated fail-fast
// for text. It returns the bytes consumed; p.inFrame stays true on a partial
// frame.
func (p *Parser) consumeData(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}

	// Zero-copy fast path: a single-frame (FIN) uncompressed message with its
	// whole payload available and nothing buffered yet aliases the input.
	if p.canAlias && len(p.msgBuf) == 0 && take == p.remaining {
		payload := src[:int(take)]
		if p.masked {
			frame.Mask(p.maskKey, 0, payload) // unmask in place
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

	// Buffered path: reassemble into msgBuf (no further aliasing for this message).
	p.canAlias = false
	start := len(p.msgBuf)
	need := start + int(take)
	if need > cap(p.msgBuf) {
		p.growMsgBuf(start, need)
	}
	p.msgBuf = p.msgBuf[:need]
	copy(p.msgBuf[start:], src[:int(take)])
	if p.masked {
		p.maskPos = frame.Mask(p.maskKey, p.maskPos, p.msgBuf[start:])
	}
	if p.msgType == Text {
		// Fail-fast: an invalid byte fails on the chunk that delivers it.
		if !p.utf8.Feed(p.msgBuf[start:]) {
			return int(take), &ProtocolError{Status: StatusInvalidPayload, Reason: "invalid UTF-8 in text message"}
		}
	}
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil // frame payload incomplete
	}
	if !p.fin {
		p.endFrame() // more fragments follow; keep the message open
		return int(take), nil
	}
	// FIN: the message is complete.
	if p.msgType == Text && !p.utf8.Done() {
		// A multi-byte sequence is left truncated at message end (RFC 6455 §8.1).
		return int(take), &ProtocolError{Status: StatusInvalidPayload, Reason: "invalid UTF-8 in text message"}
	}
	mt := p.msgType
	data := p.msgBuf
	ref := p.bigRef
	p.endFrame()
	if len(data) > bigEngageThreshold {
		// Remember this large message's realized size so the next large message on
		// this connection reaches its final size in one grow (warm streaming reuse).
		p.peakHint = len(data)
	}
	// Detach the big buffer from the parser BEFORE endMessage / delivery: `ref`
	// owns it now and returns it to the free-list only AFTER sink.Message returns.
	p.bigRef = nil
	p.endMessage()
	err := sink.Message(mt, data)
	if ref != nil {
		// Safe to recycle ONLY here: sink.Message ran Handle inline, and the echo
		// write either fully wrote `data` or COPIED its unsent tail into the per-conn
		// queue, so nothing reads `data` past this point. Recycling earlier (e.g. in
		// endMessage, which runs before delivery) would publish a still-aliased buffer
		// to the shared cross-shard free-list mid-write — a use-after-free.
		pool.PutBig(ref)
	}
	return int(take), err
}

// bigEngageThreshold is the reassembly size above which buffer growth switches
// from the fresh-make geometric path to the shared big-buffer free-list
// (internal/pool). AT OR BELOW it growth is fresh-make geometric, now sized to a
// tight power of two so a ≤64 KiB reassembly is RETAINED across messages instead
// of overshooting peakBufThreshold and being released every message.
// It equals pool.MinBig so a buffer entering the large path lands on a pooled
// class. The branch is only ever reached once a message has legitimately
// delivered more than this many bytes, so a tiny message can never trigger a
// speculative multi-hundred-MiB allocation.
const bigEngageThreshold = pool.MinBig

// growMsgBuf grows the reassembly buffer to hold at least `need` bytes, preserving
// the first `start` bytes already accumulated.
//
// Up to bigEngageThreshold it is amortized-O(n) growth: next-power-of-two ≥ need
// (factor 2, floor 512), clamped DOWN to the exact end on a FIN frame (the
// declared length only ever lowers the ceiling, so a hostile claim cannot inflate
// it; a NON-FIN fragment's p.remaining is only this fragment's tail, so clamping
// to it would defeat geometric growth and make a many-fragment message O(n²)).
// The power-of-two target keeps the realized cap tight: a fragmented 64 KiB
// message lands at exactly 65536 == peakBufThreshold and so survives endMessage's
// shrinkPeak, whereas the prior factor-8 ramp overshot to 262144 and was dropped
// to GC every message — the dominant alloc on the fragmented mid-size echo path.
//
// Above bigEngageThreshold the buffer is drawn from the shared big-buffer
// free-list so it is REUSED across messages instead of being make-d (zeroed) and
// GC-d every message — the dominant 256 MiB cost. The target jumps to the
// connection's prior realized size (peakHint) so a warm streaming connection
// reaches its final size in ONE grow; a cold connection still ramps geometrically
// but is CAPPED at pool.MaxBig rather than ballooning to the next power of eight
// (the 1 GiB-for-256 MiB over-allocation that a ~65k-fragment message hits because
// its frames never carry FIN). The superseded intermediate buffer is dropped to
// GC, not recycled — only the realized delivered buffer is returned to the
// free-list, keeping the budget for full-size buffers rather than grow scratch.
//
// The peakHint jump is a BOUNDED speculation, not a free lunch: a message that
// turns out smaller than the connection's prior peak transiently over-sizes its
// buffer to at most pool.MaxBig (256 MiB) — still strictly less than the
// pre-Phase-3 unclamped over-allocation, and bounded per connection by ReadLimit —
// and peakHint re-adapts to the smaller realized size on the next delivery, so the
// mis-size self-corrects after one message. A sub-bigEngageThreshold (≤2 MiB)
// message never enters this branch at all, so no won size is ever speculatively
// over-allocated.
// nextPow2 returns the smallest power of two ≥ n (and ≥ 1). It is used by the
// sub-bigEngageThreshold growth path so a reassembly buffer lands on a tight
// power-of-two capacity rather than overshooting; callers still floor it at 512
// and clamp it DOWN to the declared end on a FIN frame.
func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1)) // bits.Len(n-1) == ceil(log2(n)) for n>1
}

func (p *Parser) growMsgBuf(start, need int) {
	if need <= bigEngageThreshold {
		// Tightest power-of-two ≥ need (floor 512). Geometric (factor 2) so growth
		// stays amortized O(n), but — unlike the prior factor-8 ramp — it never
		// overshoots: a 64 KiB reassembly lands at EXACTLY 65536 == peakBufThreshold
		// instead of 262144, so shrinkPeak RETAINS it (cap > threshold is false) and
		// the steady-state fragmented-message path becomes allocation-free. The
		// factor-8 ramp overshot to 256 KiB and was released every message (M3),
		// giving zero reuse and ~299 KB/op of churn on the won 64 KiB echo band.
		newcap := nextPow2(need)
		if newcap < 512 {
			newcap = 512
		}
		if p.fin {
			if bound := start + int(p.remaining); bound < newcap {
				newcap = bound
			}
		}
		if newcap < need {
			newcap = need
		}
		grown := make([]byte, start, newcap)
		copy(grown, p.msgBuf)
		p.msgBuf = grown
		return
	}
	// Large reassembly (> bigEngageThreshold).
	target := need
	if g := cap(p.msgBuf) * 8; g > target {
		target = g // geometric ramp for a cold connection...
	}
	if p.peakHint > target {
		target = p.peakHint // ...or a single jump to the prior realized size when warm.
	}
	if p.fin {
		if bound := start + int(p.remaining); bound < target {
			target = bound // a single huge frame is sized exactly to its declared end.
		}
	}
	if target < need {
		target = need
	}
	nb := pool.GetBig(target) // cap == roundUpPow2(target) in [MinBig,MaxBig], or exactly target above MaxBig
	copy((*nb)[:start], p.msgBuf[:start])
	p.bigRef = nb // GetBig replaces any prior bigRef; the old buffer (already copied out) drops to GC.
	p.msgBuf = (*nb)[:start]
}

// consumeCompressed accumulates a permessage-deflate message's raw compressed
// body across frames into compBuf (capped by the zip-bomb decompression cap),
// then on FIN inflates it (1009 on overflow, 1002 on a corrupt stream), validates
// UTF-8 on the DECOMPRESSED bytes for text (1007), and delivers it. It returns
// the bytes consumed; p.inFrame stays true on a partial frame.
func (p *Parser) consumeCompressed(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}
	capLimit := p.decompressCap()
	if len(p.compBuf) > capLimit {
		// DEFLATE cannot expand, so a compressed body past the decompressed cap
		// would exceed it once inflated: surface as 1009, like collectCompressed.
		// Reachable with compRef live for a FRAGMENTED compressed body whose
		// accumulation crosses capLimit across frames: with ReadLimit unset
		// capLimit defaults to 32MiB while compRef's cap is bounded by
		// MaxMid=2MiB, so compBuf can grow past capLimit while the pooled compRef
		// is still pinned. The PutMid here returns that pooled buffer (no leak,
		// no double-free) before surfacing the overflow.
		if p.compRef != nil {
			pool.PutMid(p.compRef)
			p.compRef = nil
			p.compBuf = nil
		}
		return int(take), &ProtocolError{Status: StatusMessageTooBig, Reason: "read limit exceeded"}
	}
	start := len(p.compBuf)
	p.compBuf = append(p.compBuf, src[:int(take)]...)
	if p.masked {
		p.maskPos = frame.Mask(p.maskKey, p.maskPos, p.compBuf[start:])
	}
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil
	}
	if !p.fin {
		p.endFrame() // more compressed fragments follow
		return int(take), nil
	}
	// FIN: the whole compressed body is now present in compBuf. Record its realized
	// length BEFORE Decompress consumes/recycles compBuf, so the NEXT same-size
	// message's first (FIN=0) fragment can pre-size compBuf in one GetMid (beginFrame
	// reads compHint). len(compBuf) is the true body length even on the stale-SMALL
	// grown path (compBuf reallocated past the pooled cap) — exactly what the next
	// pre-size wants.
	p.compHint = len(p.compBuf)
	// FIN: inflate the whole body. Pre-size the destination from the connection's
	// last realized inflated size (warm streaming skips the geometric ramp); the
	// pooled buffer is recycled fleet-wide, so an idle conn pins zero inflated bytes.
	dst := p.inflated[:0]
	if p.inflatedHint >= pool.MinMid && p.inflatedHint <= pool.MaxMid {
		p.inflatedRef = pool.GetMid(p.inflatedHint)
		dst = (*p.inflatedRef)[:0]
	}
	out, derr := pmd.PoolFor(nil).Decompress(dst, p.compBuf, capLimit)
	// compBuf is dead the instant Decompress returns (it read the whole body and
	// only appended the 4-byte sync-flush tail into spare cap, never re-reading):
	// recycle it BEFORE delivery — never aliased downstream, and this also covers
	// the error path below so a failed inflate leaks no pooled buffer.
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
	p.inflatedHint = len(out) // realized size for the next echo (plain int)
	if p.msgType == Text {
		// UTF-8 applies to the DECOMPRESSED bytes (RFC 6455 §8.1 over RFC 7692).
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
	// Detach the pooled inflated ref BEFORE delivery; recycle it only AFTER
	// sink.Message returns (the inline echo write has by then consumed or COPIED
	// out). cap-identity (A5): GetMid returns cap == class(hint) and Decompress only
	// changes cap by doubling, so cap(out) == cap(*ref) IFF out is the
	// un-reallocated pooled buffer — preventing a double-Put (out==ref) and a slot
	// leak (Decompress grew). This mirrors consumeData's bigRef detach-then-defer.
	ref := p.inflatedRef
	p.inflatedRef = nil
	if ref != nil && cap(out) == cap(*ref) {
		*ref = out       // out IS the pooled buffer → deferred PutMid after delivery
		p.inflated = nil // do not retain a pooled buffer per-conn (idle pins 0)
	} else {
		if ref != nil {
			// Decompress grew (hint too small): the pooled buffer is abandoned, its
			// bytes already copied into out, so recycle it NOW; out is fresh-make.
			pool.PutMid(ref)
			ref = nil
		}
		p.inflated = out // unpooled / grown: today's retain (endMessage drops if >64KiB)
	}
	p.endMessage()
	err := sink.Message(mt, out)
	if ref != nil {
		pool.PutMid(ref) // SAFE ONLY here: the echo write consumed/copied out
	}
	return int(take), err
}

// handleClose parses a received Close payload and applies the RFC 6455 §5.5.1
// validation precedence (payload length, then close-code validity, then reason
// UTF-8), mirroring handleClose: a length-1 payload, an invalid code, or a
// non-UTF-8 reason is a 1002 protocol error; an empty payload is a clean 1005
// close; otherwise a clean close with the peer's code and reason.
func (p *Parser) handleClose(payload []byte) error {
	code, reason, perr := frame.ParseClose(payload)
	if perr == frame.ErrClosePayloadLength {
		return protoErr("invalid close frame payload length")
	}
	// Code-first precedence: a payload with both a bad code and a bad reason
	// reports the bad code.
	if len(payload) >= 2 {
		if cc := int(binary.BigEndian.Uint16(payload[:2])); !frame.IsValidReceivedCloseCode(cc) {
			return protoErr("invalid close code")
		}
	}
	if perr == frame.ErrCloseReasonUTF8 {
		return protoErr("invalid UTF-8 in close reason")
	}
	// Valid close: copy the reason out so it survives the parse buffer.
	return &CloseError{Code: Status(code), Reason: string(reason)}
}

// decompressCap is the maximum decompressed size allowed for an inbound
// permessage-deflate message (the zip-bomb cap): the read limit when set,
// otherwise the 32 MiB default; always > 0 so the pmd guard is never disabled.
func (p *Parser) decompressCap() int {
	if p.cfg.ReadLimit > 0 {
		return int(p.cfg.ReadLimit)
	}
	return defaultMaxMessageSize
}

// endFrame resets the per-frame cursor and header state to begin the next frame.
// It does NOT touch the message-reassembly state (a non-FIN data frame keeps the
// message open across the next header).
func (p *Parser) endFrame() {
	p.inFrame = false
	p.hdrLen = 0
	p.hdrNeed = 0
}

// presizeCap bounds how much of a single uncompressed data frame's DECLARED
// length beginFrame pre-reserves for the reassembly buffer (mirroring read.go's
// maxReadAheadAlloc): a 14-byte header can claim up to 2^63-1 payload bytes, so
// the claim is trusted only up to this cap; everything past it is committed
// geometrically as bytes actually arrive (consumeData).
const presizeCap = 64 << 10

// peakBufThreshold is the capacity above which a reassembly/compression buffer is
// RELEASED (rather than retained at len 0) once its message has been delivered
// (M3): a connection that once received one large message must not pin its peak
// buffers (up to ReadLimit) for its whole lifetime — N idle connections × that
// peak is a memory-amplification DoS. Sub-threshold buffers are kept so the common
// small-message path stays allocation-free; only an oversized buffer is dropped.
const peakBufThreshold = 64 << 10

// compressedPeakBufThreshold is the (higher) retention bound for the COMPRESSED
// permessage-deflate accumulation buffer (compBuf). A 64 KiB message that is
// INCOMPRESSIBLE (e.g. random) deflates to slightly MORE than 64 KiB, so compBuf
// grows (via append) to the ~80 KiB size class — just over peakBufThreshold — and
// the plain shrinkPeak would release it after every message and force a fresh
// grow+copy on the next (measured as ~1.4s of runtime.growslice memmove on the
// 64 KiB random/deflate echo, the dominant gap vs gws). 128 KiB retains it while
// staying as close as practical to the 64 KiB M3 bound. Buffers larger than this
// (a genuinely large compressed body) are still released.
//
// HONEST M3 NOTE: this is NOT free for the idle-memory budget. A connection that
// processes one >64 KiB compressed message and then goes idle now pins its compBuf
// at up to this bound (128 KiB) instead of releasing it — i.e. the
// compressed-then-idle ceiling rises from 64 KiB to 128 KiB per such buffer. A
// connection that never compressed pins nothing (compBuf stays nil). The
// DECOMPRESSED output (inflated) is NOT retained here: a 64 KiB body inflates to
// exactly 65536, already kept by the plain 64 KiB shrinkPeak, so inflated needs no
// raised bound.
const compressedPeakBufThreshold = 128 << 10

// shrinkPeak returns b reset to length 0 for reuse, except when its capacity
// exceeds peakBufThreshold, in which case it returns nil so the large backing
// array can be garbage-collected (M3).
func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

// shrinkPeakComp is shrinkPeak with the higher compressedPeakBufThreshold, for the
// deflate accumulation/output buffers (see the threshold's doc for why).
func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

// endMessage clears the message-reassembly state after a complete data message is
// delivered, retaining sub-threshold buffers' capacity for reuse and releasing
// any that grew oversized so an idle connection does not pin peak memory (M3).
func (p *Parser) endMessage() {
	p.msgType = 0
	p.compressed = false
	p.canAlias = false
	p.msgCount = 0
	p.msgBuf = shrinkPeak(p.msgBuf)
	p.compBuf = shrinkPeakComp(p.compBuf) // compressed input: ~80KiB for incompressible 64KiB
	p.inflated = shrinkPeak(p.inflated)   // decompressed output: ≤64KiB for a 64KiB body, plain bound suffices
}

// protoErr builds a 1002 framing-violation error.
func protoErr(reason string) *ProtocolError {
	return &ProtocolError{Status: StatusProtocolError, Reason: reason}
}
