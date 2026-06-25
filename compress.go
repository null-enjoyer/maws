package maws

import (
	"errors"
	"io"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
)

const defaultCompressionLevel = 1

var errInvalidDeflate = errors.New("ws: invalid compressed message")

func negotiateCompression(extHeaders []string) (responseValue string, ok bool) {
	offers, err := httphead.ParseExtensions(extHeaders)
	if err != nil {
		return "", false
	}
	_, resp, ok := httphead.NegotiateDeflate(offers, httphead.DeflateConfig{
		ServerNoContextTakeover:    true,
		ClientNoContextTakeover:    true,
		DeclineReducedServerWindow: true,
	})
	return resp, ok
}

func clientDeflateOffer() string {
	return httphead.OfferDeflate(httphead.DeflateParams{
		ServerNoContextTakeover: true,
		ClientNoContextTakeover: true,
	})
}

func applyDeflateResponse(extHeaders []string) bool {
	exts, err := httphead.ParseExtensions(extHeaders)
	if err != nil {
		return false
	}
	_, ok := httphead.AcceptDeflateResponse(exts)
	return ok
}

func (c *Conn) enableCompression() {
	c.readDeflate = true
	c.writeDeflate = true
	c.enableWriteCompression = true
	c.compressionLevel = defaultCompressionLevel
}

func (c *Conn) shouldCompressData(op frame.Opcode, n int) bool {
	if !c.writeDeflate || !c.enableWriteCompression {
		return false
	}
	if op != frame.OpText && op != frame.OpBinary {
		return false
	}
	return n > 0
}

func (c *Conn) decompressCap() int {
	if c.readLimit > 0 {
		return int(c.readLimit)
	}
	return defaultMaxMessageSize
}

func (c *Conn) compress(src []byte) ([]byte, error) {
	dst := c.writeCompBuf[:0]
	if len(src) >= pool.MinMid {
		if n := len(src) + len(src)>>6 + 64; n <= pool.MaxMid {
			c.writeCompRef = pool.GetMid(n)
			dst = (*c.writeCompRef)[:0]
		}
	}
	out, err := pmd.PoolFor(c.flateFactory).Compress(dst, src, c.compressionLevel)
	if err != nil {
		if c.writeCompRef != nil {
			pool.PutMid(c.writeCompRef)
			c.writeCompRef = nil
		}
		return nil, err
	}
	if c.writeCompRef != nil && cap(out) != cap(*c.writeCompRef) {
		pool.PutMid(c.writeCompRef)
		c.writeCompRef = nil
	}
	c.writeCompBuf = out
	return out, nil
}

func (c *Conn) decompress(comp []byte) ([]byte, error) {
	return pmd.PoolFor(c.flateFactory).Decompress(nil, comp, c.decompressCap())
}

func (c *Conn) collectCompressed() ([]byte, error) {
	capLimit := c.decompressCap()
	buf := c.readCompBuf[:0]
	for {
		for c.readRemaining > 0 {
			if len(buf) > capLimit {
				_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
				c.readCompBuf = buf
				return nil, c.fatalReadError(errReadLimit)
			}
			chunk := c.readRemaining
			if chunk > maxReadAheadAlloc {
				chunk = maxReadAheadAlloc
			}
			off := len(buf)
			end := off + int(chunk)
			if end > cap(buf) {
				grown := make([]byte, end, growCompCap(end))
				copy(grown, buf)
				buf = grown
			} else {
				buf = buf[:end]
			}
			n, err := c.br.Read(buf[off:end])
			buf = buf[:off+n]
			if n > 0 {
				if c.readMasked {
					c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, buf[off:off+n])
				}
				c.readRemaining -= int64(n)
			}
			if err != nil {
				c.readCompBuf = buf
				return nil, c.fatalReadError(mapReadErr(err))
			}
		}
		if c.readFinal {
			break
		}
		if err := c.advanceFrame(); err != nil {
			c.readCompBuf = buf
			return nil, err
		}
	}
	c.readCompBuf = buf
	return buf, nil
}

func growCompCap(need int) int {
	n := 512
	for n < need {
		n *= 2
	}
	return n
}

func (c *Conn) inflateMessage() ([]byte, error) {
	comp, err := c.collectCompressed()
	if err != nil {
		return nil, err
	}
	out, err := c.decompress(comp)
	if err != nil {
		if err == pmd.ErrTooLarge {
			_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
			return nil, c.fatalReadError(errReadLimit)
		}
		_ = c.writeControl(frame.OpClose, formatClose(StatusProtocolError, "invalid compressed data"))
		return nil, c.fatalReadError(errInvalidDeflate)
	}
	if c.readMsgType == Text {
		c.readUTF8.Reset()
		if !c.readUTF8.Feed(out) || !c.readUTF8.Done() {
			_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
			return out, c.fatalReadError(errInvalidUTF8)
		}
	}
	return out, nil
}

func (c *Conn) readInflatedRead(p []byte) (int, error) {
	if !c.readInflateDone {
		out, err := c.inflateMessage()
		if err != nil {
			return 0, err
		}
		c.readInflated = out
		c.readInflatedPos = 0
		c.readInflateDone = true
	}
	if c.readInflatedPos >= len(c.readInflated) {
		c.readMsgType = 0
		c.readCompBuf = shrinkPeakComp(c.readCompBuf)
		c.readInflated = shrinkPeak(c.readInflated)
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	n := copy(p, c.readInflated[c.readInflatedPos:])
	c.readInflatedPos += n
	return n, nil
}
