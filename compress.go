package maws

import (
	"errors"
	"io"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
)

// defaultCompressionLevel is the flate compression level used when
// permessage-deflate is enabled (1 favors speed over ratio).
const defaultCompressionLevel = 1

// errInvalidDeflate is returned when an inbound compressed message cannot be
// inflated (corrupt or malformed deflate stream).
var errInvalidDeflate = errors.New("ws: invalid compressed message")

// negotiateCompression is the server side of the permessage-deflate handshake.
// It parses the client's offered Sec-WebSocket-Extensions headers and, if a
// compatible offer is found, returns the extension response header value to echo
// and ok=true. Both directions use no_context_takeover and a reduced server
// window is declined.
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

// clientDeflateOffer builds the Sec-WebSocket-Extensions value a client sends to
// offer permessage-deflate with no_context_takeover in both directions.
func clientDeflateOffer() string {
	return httphead.OfferDeflate(httphead.DeflateParams{
		ServerNoContextTakeover: true,
		ClientNoContextTakeover: true,
	})
}

// applyDeflateResponse is the client side of the handshake: it parses the
// server's extension response headers and reports whether permessage-deflate was
// accepted.
func applyDeflateResponse(extHeaders []string) bool {
	exts, err := httphead.ParseExtensions(extHeaders)
	if err != nil {
		return false
	}
	_, ok := httphead.AcceptDeflateResponse(exts)
	return ok
}

// enableCompression turns on permessage-deflate for both reading and writing at
// the default compression level. It is called after a successful handshake
// negotiation.
func (c *Conn) enableCompression() {
	c.writeDeflate = true
	c.enableWriteCompression = true
	c.compressionLevel = defaultCompressionLevel
	// The inbound deflate flag lives on the pull-mode read state, which an
	// Engine-driven connection (reads handled by the parser) does not carry.
	if c.connRead != nil {
		c.readDeflate = true
	}
}

// shouldCompressData reports whether an outbound data frame should be compressed:
// write compression must be enabled, the opcode must be a data opcode, and the
// payload must be non-empty.
func (c *Conn) shouldCompressData(op frame.Opcode, n int) bool {
	if !c.writeDeflate || !c.enableWriteCompression {
		return false
	}
	if op != frame.OpText && op != frame.OpBinary {
		return false
	}
	return n > 0
}

// decompressCap returns the maximum allowed decompressed message size: the
// configured read limit if set, otherwise the package default.
func (c *Conn) decompressCap() int {
	if c.readLimit > 0 {
		return int(c.readLimit)
	}
	return defaultMaxMessageSize
}

// compress deflates src and returns the compressed bytes. By default it reuses
// the connection's inline scratch (writeCompBuf). For large inputs it instead
// borrows a pooled mid-size buffer sized to the deflate worst case
// (len + len/64 + 64 bytes of stored-block overhead), tracked in writeCompRef so
// the caller can return it after the frame is written. If the compressor had to
// reallocate (the returned slice no longer backs the pooled buffer), the pooled
// buffer is returned here. The result aliases internal state and is valid only
// until the next compress call.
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

// decompress inflates comp into a freshly allocated buffer, enforcing the
// connection's decompressed-size cap. It returns pmd.ErrTooLarge if the output
// would exceed that cap.
func (c *Conn) decompress(comp []byte) ([]byte, error) {
	return pmd.PoolFor(c.flateFactory).Decompress(nil, comp, c.decompressCap())
}

// collectCompressed reads the full compressed payload of the current message,
// following continuation frames until the final frame is consumed, and returns
// the (unmasked) compressed bytes. The accumulator is grown geometrically and
// reads are capped per iteration at maxReadAheadAlloc. If the accumulated
// compressed size exceeds the decompressed-size cap it sends a Close frame and
// returns a fatal read error. The returned slice is stored in readCompBuf for
// reuse on the next message.
func (c *Conn) collectCompressed() ([]byte, error) {
	capLimit := c.decompressCap()
	buf := c.readCompBuf[:0]
	for {
		for c.readRemaining > 0 {
			// Bound the compressed input by the message-size cap so an oversized
			// stream is rejected without reading it all.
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
				// Unmask in place, carrying the mask position across reads.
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
		// More fragments follow: advance to the next continuation frame.
		if err := c.advanceFrame(); err != nil {
			c.readCompBuf = buf
			return nil, err
		}
	}
	c.readCompBuf = buf
	return buf, nil
}

// growCompCap returns the smallest power of two that is at least need (and at
// least 512), used to size the compressed-read accumulator.
func growCompCap(need int) int {
	n := 512
	for n < need {
		n *= 2
	}
	return n
}

// inflateMessage collects and decompresses the current compressed message,
// returning the inflated payload. On a too-large result it sends Close
// (MessageTooBig); on any other inflate failure it sends Close (ProtocolError).
// For text messages the inflated bytes are validated as UTF-8, sending Close
// (InvalidPayload) on failure. Each failure path returns a fatal read error.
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

// readInflatedRead drains the current compressed message through an io.Reader
// interface. The first call inflates the whole message and caches it; subsequent
// calls copy from the cached buffer. When exhausted it resets the read message
// state, shrinks the scratch buffers, and returns io.EOF. A zero-length p
// returns (0, nil) without consuming data.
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

// writeInflatedTo drains the current compressed message into w for the
// messageReader.WriteTo path. The message is inflated and cached exactly as
// readInflatedRead does; the remainder is then written straight from the cached
// buffer (the io.Writer contract forbids w from retaining the slice) and the
// end-of-message state resets mirror readInflatedRead's io.EOF branch. A short
// or failed write leaves readInflatedPos at the unwritten bytes so a later
// Read or WriteTo resumes where this one stopped. gen goes stale when w.Write
// re-enters the connection and supersedes the draining reader; the
// end-of-message resets then belong to the new message and must be skipped.
func (c *Conn) writeInflatedTo(w io.Writer, gen uint64) (int64, error) {
	if !c.readInflateDone {
		out, err := c.inflateMessage()
		if err != nil {
			return 0, err
		}
		c.readInflated = out
		c.readInflatedPos = 0
		c.readInflateDone = true
	}
	var total int64
	if c.readInflatedPos < len(c.readInflated) {
		n, err := w.Write(c.readInflated[c.readInflatedPos:])
		c.readInflatedPos += n
		total = int64(n)
		if err != nil {
			return total, err
		}
		if c.readInflatedPos < len(c.readInflated) {
			return total, io.ErrShortWrite
		}
	}
	if gen != c.readerGen {
		return total, nil
	}
	c.readMsgType = 0
	c.readCompBuf = shrinkPeakComp(c.readCompBuf)
	c.readInflated = shrinkPeak(c.readInflated)
	return total, nil
}
