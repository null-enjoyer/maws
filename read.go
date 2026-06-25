package maws

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/null-enjoyer/maws/internal/frame"
)

const (
	frameFINBit   byte = 0x80
	frameMaskBit  byte = 0x80
	frameLen7Bits byte = 0x7f
)

var (
	errReadLimit     = errors.New("ws: read limit exceeded")
	errInvalidUTF8   = errors.New("ws: invalid UTF-8 in text message")
	errUnexpectedEOF = errors.New("ws: unexpected EOF")
	errEngineRead    = errors.New("ws: read methods are unavailable on an Engine connection; the Engine delivers messages to Handler.Handle")
)

type protocolError struct{ msg string }

func (e *protocolError) Error() string { return "ws: protocol error: " + e.msg }

func mapReadErr(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errUnexpectedEOF
	}
	return err
}

func (c *Conn) fatalReadError(err error) error {
	if c.readErr == nil {
		c.readErr = err
	}
	return c.readErr
}

func (c *Conn) failProtocol(reason string) error {
	_ = c.writeControl(frame.OpClose, formatClose(StatusProtocolError, reason))
	return c.fatalReadError(&protocolError{msg: reason})
}

func (c *Conn) advanceFrame() error {
	if _, err := io.ReadFull(c.br, c.readHeaderBuf[:2]); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	b0, b1 := c.readHeaderBuf[0], c.readHeaderBuf[1]

	op := frame.Opcode(b0 & 0x0f)
	rsv1OK := c.readDeflate && c.readMsgType == 0 && (op == frame.OpText || op == frame.OpBinary)
	if b0&(frame.RSV2Bit|frame.RSV3Bit) != 0 || (b0&frame.RSV1Bit != 0 && !rsv1OK) {
		return c.failProtocol("RSV bit set without negotiated extension")
	}
	masked := b1&frameMaskBit != 0
	switch {
	case op.IsReserved():
		return c.failProtocol("reserved opcode")
	case op.IsControl():
		if b0&frameFINBit == 0 {
			return c.failProtocol("fragmented control frame")
		}
		if b1&frameLen7Bits > frame.MaxControlPayload {
			return c.failProtocol("control frame payload too long")
		}
	case op == frame.OpContinuation:
		if c.readMsgType == 0 {
			return c.failProtocol("unexpected continuation frame")
		}
	default:
		if c.readMsgType != 0 {
			return c.failProtocol("expected continuation frame")
		}
	}
	if masked != c.isServer {
		if c.isServer {
			return c.failProtocol("unmasked frame from client")
		}
		return c.failProtocol("masked frame from server")
	}

	hdrEnd := frame.HeaderSize(b0, b1)
	if hdrEnd > 2 {
		if _, err := io.ReadFull(c.br, c.readHeaderBuf[2:hdrEnd]); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
	}
	h, _, err := frame.DecodeHeader(c.readHeaderBuf[:hdrEnd])
	if err != nil {
		return c.failProtocol("invalid frame length encoding")
	}

	if h.Opcode.IsControl() {
		return c.handleControl(h)
	}

	if h.Opcode == frame.OpContinuation {
		c.readMsgCount += h.Length
	} else {
		c.readMsgCount = h.Length
		c.readCompressed = h.RSV1
		if h.Opcode == frame.OpText {
			c.readMsgType = Text
			c.readUTF8.Reset()
		} else {
			c.readMsgType = Binary
		}
	}
	if c.readLimit > 0 && c.readMsgCount > c.readLimit {
		_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
		return c.fatalReadError(errReadLimit)
	}
	c.readFinal = h.FIN
	c.readRemaining = h.Length
	c.readMasked = h.Masked
	c.readMaskKey = h.MaskKey
	c.readMaskPos = 0
	return nil
}

func (c *Conn) handleControl(h frame.Header) error {
	payload := c.readControlBuf[:h.Length]
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	if h.Masked {
		frame.Mask(h.MaskKey, 0, payload)
	}
	switch h.Opcode {
	case frame.OpPing:
		_ = c.writeControl(frame.OpPong, payload)
		return nil
	case frame.OpPong:
		return nil
	default:
		return c.handleClose(payload)
	}
}

func (c *Conn) handleClose(payload []byte) error {
	code, reason, perr := frame.ParseClose(payload)
	if perr == frame.ErrClosePayloadLength {
		return c.failProtocol("invalid close frame payload length")
	}
	if len(payload) >= 2 {
		if cc := int(binary.BigEndian.Uint16(payload[:2])); !frame.IsValidReceivedCloseCode(cc) {
			return c.failProtocol("invalid close code")
		}
	}
	if perr == frame.ErrCloseReasonUTF8 {
		return c.failProtocol("invalid UTF-8 in close reason")
	}
	if !c.closeSent {
		_ = c.writeControl(frame.OpClose, formatClose(StatusCode(code), ""))
	}
	return c.fatalReadError(&closeError{code: StatusCode(code), reason: string(reason)})
}

func (c *Conn) beginMessage() (MessageType, error) {
	if c.br == nil {
		return 0, errEngineRead
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	c.readerGen++
	c.readCompressed = false
	c.readInflateDone = false
	c.readInflated = nil
	c.readInflatedPos = 0
	for c.readMsgType != 0 {
		if c.readRemaining > 0 {
			if err := c.discard(c.readRemaining); err != nil {
				return 0, err
			}
			c.readRemaining = 0
		}
		if c.readFinal {
			c.readMsgType = 0
			break
		}
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	for c.readMsgType == 0 {
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	return c.readMsgType, nil
}

func (c *Conn) discard(n int64) error {
	for n > 0 {
		chunk := n
		if chunk > 1<<30 {
			chunk = 1 << 30
		}
		if _, err := c.br.Discard(int(chunk)); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
		n -= chunk
	}
	return nil
}

func (c *Conn) NextReader() (MessageType, io.Reader, error) {
	mt, err := c.beginMessage()
	if err != nil {
		return 0, nil, err
	}
	return mt, &messageReader{c: c, gen: c.readerGen}, nil
}

type messageReader struct {
	c   *Conn
	gen uint64
}

func (r *messageReader) Read(p []byte) (int, error) {
	c := r.c
	if r.gen != c.readerGen {
		return 0, io.EOF
	}
	if c.readMsgType == 0 {
		return 0, io.EOF
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readCompressed {
		return c.readInflatedRead(p)
	}
	for {
		if c.readRemaining == 0 {
			if c.readFinal {
				if c.readMsgType == Text && !c.readUTF8.Done() {
					_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
					return 0, c.fatalReadError(errInvalidUTF8)
				}
				c.readMsgType = 0
				return 0, io.EOF
			}
			if err := c.advanceFrame(); err != nil {
				return 0, err
			}
			continue
		}
		if len(p) == 0 {
			return 0, nil
		}
		if int64(len(p)) > c.readRemaining {
			p = p[:c.readRemaining]
		}
		n, err := c.br.Read(p)
		if n > 0 {
			if c.readMasked {
				c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, p[:n])
			}
			c.readRemaining -= int64(n)
			if c.readMsgType == Text && !c.readUTF8.Feed(p[:n]) {
				_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
				return n, c.fatalReadError(errInvalidUTF8)
			}
		}
		if err != nil {
			return n, c.fatalReadError(mapReadErr(err))
		}
		return n, nil
	}
}

const maxReadAheadAlloc = 64 << 10

func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	mt, r, err := c.NextReader()
	if err != nil {
		return 0, nil, err
	}
	ahead := c.readRemaining
	if ahead > maxReadAheadAlloc {
		ahead = maxReadAheadAlloc
	}
	buf := make([]byte, 0, ahead)
	for {
		if len(buf) == cap(buf) {
			var knownRemaining int64
			if c.readFinal && !c.readCompressed {
				knownRemaining = c.readRemaining
			}
			buf = growReadBuf(buf, knownRemaining)
		}
		n, rerr := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if rerr == io.EOF {
			return mt, buf, nil
		}
		if rerr != nil {
			return mt, buf, rerr
		}
	}
}

func growReadBuf(buf []byte, knownRemaining int64) []byte {
	factor := 8
	if knownRemaining <= 0 {
		factor = 2
	}
	n := cap(buf) * factor
	if n < 512 {
		n = 512
	}
	if knownRemaining > 0 {
		if total := int64(len(buf)) + knownRemaining; int64(n) >= total {
			n = int(total) + 1
		}
	}
	grown := make([]byte, len(buf), n)
	copy(grown, buf)
	return grown
}
