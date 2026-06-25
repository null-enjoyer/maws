package proto

import (
	"encoding/binary"
	"math/bits"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

const (
	finBit   byte = 0x80
	maskBit  byte = 0x80
	len7Bits byte = 0x7f
)

type Parser struct {
	cfg Config

	hdr     [frame.MaxHeaderSize]byte
	hdrLen  int
	hdrNeed int

	inFrame   bool
	remaining int64
	masked    bool
	maskKey   [4]byte
	maskPos   int
	opcode    frame.Opcode
	fin       bool

	msgType    MessageType
	compressed bool
	canAlias   bool
	msgCount   int64
	msgBuf     []byte
	compBuf    []byte
	inflated   []byte
	utf8       utf8x.Validator

	bigRef   *[]byte
	peakHint int

	compRef      *[]byte
	inflatedRef  *[]byte
	inflatedHint int
	compHint     int

	ctlBuf [frame.MaxControlPayload]byte
	ctlLen int
}

func NewParser(cfg Config) *Parser { return &Parser{cfg: cfg} }

func (p *Parser) InMessage() bool { return p.remaining > 0 || p.msgType != 0 }

func (p *Parser) Parse(in []byte, sink Sink) (consumed int, err error) {
	i := 0
	for i < len(in) {
		if !p.inFrame {
			for p.hdrLen < 2 && i < len(in) {
				p.hdr[p.hdrLen] = in[i]
				p.hdrLen++
				i++
			}
			if p.hdrLen < 2 {
				return i, nil
			}
			if p.hdrNeed == 0 {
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
				return i, nil
			}
			if e := p.beginFrame(); e != nil {
				return i, e
			}
		}

		avail := int64(len(in) - i)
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

func (p *Parser) validateFixedHeader() error {
	b0, b1 := p.hdr[0], p.hdr[1]
	op := frame.Opcode(b0 & 0x0f)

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

func (p *Parser) beginFrame() error {
	h, _, err := frame.DecodeHeader(p.hdr[:p.hdrNeed])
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

func (p *Parser) consumeData(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}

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
	ref := p.bigRef
	p.endFrame()
	if len(data) > bigEngageThreshold {
		p.peakHint = len(data)
	}
	p.bigRef = nil
	p.endMessage()
	err := sink.Message(mt, data)
	if ref != nil {
		pool.PutBig(ref)
	}
	return int(take), err
}

const bigEngageThreshold = pool.MinBig

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(n-1))
}

func (p *Parser) growMsgBuf(start, need int) {
	if need <= bigEngageThreshold {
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
	target := need
	if g := cap(p.msgBuf) * 8; g > target {
		target = g
	}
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
	nb := pool.GetBig(target)
	copy((*nb)[:start], p.msgBuf[:start])
	p.bigRef = nb
	p.msgBuf = (*nb)[:start]
}

func (p *Parser) consumeCompressed(src []byte, avail int64, sink Sink) (int, error) {
	take := avail
	if take > p.remaining {
		take = p.remaining
	}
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
	p.compBuf = append(p.compBuf, src[:int(take)]...)
	if p.masked {
		p.maskPos = frame.Mask(p.maskKey, p.maskPos, p.compBuf[start:])
	}
	p.remaining -= take
	if p.remaining > 0 {
		return int(take), nil
	}
	if !p.fin {
		p.endFrame()
		return int(take), nil
	}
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

func (p *Parser) decompressCap() int {
	if p.cfg.ReadLimit > 0 {
		return int(p.cfg.ReadLimit)
	}
	return defaultMaxMessageSize
}

func (p *Parser) endFrame() {
	p.inFrame = false
	p.hdrLen = 0
	p.hdrNeed = 0
}

const presizeCap = 64 << 10

const peakBufThreshold = 64 << 10

const compressedPeakBufThreshold = 128 << 10

func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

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
