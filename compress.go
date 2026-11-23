package maws

import (
	"errors"
	"io"
	"math"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
)

// defaultCompressionLevel is the flate level used for permessage-deflate (1
// favors speed over ratio)
const defaultCompressionLevel = 1

var errInvalidDeflate = errors.New("ws: invalid compressed message")

// negotiateCompression selects the client's permessage-deflate offer and returns the
// response header to echo, with ok on a compatible offer. Both directions use
// no_context_takeover, a reduced server window is declined
func negotiateCompression(offers []httphead.Extension) (responseValue string, ok bool) {
	_, resp, ok := httphead.NegotiateDeflate(offers, httphead.DeflateConfig{
		ServerNoContextTakeover:    true,
		ClientNoContextTakeover:    true,
		DeclineReducedServerWindow: true,
	})
	return resp, ok
}

// clientDeflateOffer builds the Sec-WebSocket-Extensions value offering
// permessage-deflate with no_context_takeover in both directions
func clientDeflateOffer() string {
	return httphead.OfferDeflate(httphead.DeflateParams{
		ServerNoContextTakeover: true,
		ClientNoContextTakeover: true,
	})
}

// enableCompression turns on permessage-deflate for reading and writing at the
// default level, after a successful handshake negotiation
func (c *Conn) enableCompression() {
	c.writeDeflate = true
	c.enableWriteCompression = true
	c.compressionLevel = defaultCompressionLevel
	// The inbound deflate flag lives on the pull-mode read state, which an
	// Engine-driven connection does not carry
	if c.connRead != nil {
		c.readDeflate = true
	}
}

// shouldCompressData reports whether an outbound data frame should be compressed:
// write compression enabled, a data opcode, and a non-empty payload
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
// configured read limit, or 0 (unlimited) when the limit is disabled
func (c *Conn) decompressCap() int {
	return satReadLimit(c.readLimit.Load())
}

// satReadLimit narrows an int64 read limit to int, saturating at the platform int
// max. On a 32-bit build int(limit) could wrap a large limit to <=0, reading as
// unlimited and disabling the deflate-bomb ceiling. A non-positive limit maps to 0
// (unlimited)
func satReadLimit(limit int64) int {
	if limit <= 0 {
		return 0
	}
	if limit > math.MaxInt {
		return math.MaxInt
	}
	return int(limit)
}

// compress deflates src and returns the compressed bytes. It reuses the inline
// scratch, or for large inputs borrows a pooled mid buffer tracked in writeCompRef
// for the caller to return after the frame is written. The result aliases internal
// state and is valid only until the next compress call
func (c *Conn) compress(src []byte) ([]byte, error) {
	dst := c.writeCompBuf[:0]
	if len(src) >= pool.MinMid {
		if n := len(src) + len(src)>>6 + 64; n <= pool.MaxMid {
			c.writeCompRef = pool.GetMid(n)
			dst = (*c.writeCompRef)[:0]
		}
	}
	out, err := c.flatePool.Compress(dst, src, c.compressionLevel)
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

// decompress inflates comp, returning pmd.ErrTooLarge if the output would exceed
// the decompressed-size cap. The destination is seeded from the previous message's
// buffer or a pooled buffer sized by the previous inflated length, so steady
// same-size traffic inflates in place instead of regrowing from 512 bytes
func (c *Conn) decompress(comp []byte) ([]byte, error) {
	capLimit := c.decompressCap()
	dst := c.readInflated[:0]
	if size := midInflateSize(c.readInflatedHint, capLimit); size > 0 {
		c.readInflatedRef = pool.GetMid(size)
		dst = (*c.readInflatedRef)[:0]
	}
	out, err := c.flatePool.Decompress(dst, comp, capLimit)
	if err != nil {
		c.releaseInflated()
		return nil, err
	}
	// A message larger than the hint outgrows the pooled buffer: hand it back
	if c.readInflatedRef != nil && cap(out) != cap(*c.readInflatedRef) {
		pool.PutMid(c.readInflatedRef)
		c.readInflatedRef = nil
	}
	c.readInflatedHint = len(out)
	return out, nil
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

// releaseInflated returns the pooled inflate buffer, if held, and drops the alias
// into it
func (c *Conn) releaseInflated() {
	if c.readInflatedRef != nil {
		pool.PutMid(c.readInflatedRef)
		c.readInflatedRef = nil
		c.readInflated = nil
	}
}

// endInflated recycles the per-message deflate buffers after the consumer drains
// the message: pooled buffers returned, moderate heap buffers kept, oversized
// dropped
func (c *Conn) endInflated() {
	c.readCompBuf = shrinkPeakComp(c.readCompBuf)
	c.releaseInflated()
	c.readInflated = shrinkPeak(c.readInflated)
}

// startCompBuf returns the accumulator for the inbound compressed message, presized
// to the opening frame's length when unfragmented (then the exact compressed size)
// else to the previous message's compressed size, borrowing a pooled buffer tracked
// in readCompRef. Pool classes stay within the compressed-input budget
func (c *Conn) startCompBuf(capLimit int) []byte {
	size := c.readCompHint
	if c.readFinal && c.readRemaining <= int64(pool.MaxMid) {
		size = int(c.readRemaining)
	}
	if size >= pool.MinMid && size <= pool.MaxMid && (capLimit <= 0 || growCompCap(size) <= capLimit) {
		c.readCompRef = pool.GetMid(size)
		return (*c.readCompRef)[:0]
	}
	if capLimit > 0 && cap(c.readCompBuf) > capLimit {
		c.readCompBuf = nil
	}
	return c.readCompBuf[:0]
}

// releaseComp returns the pooled compressed accumulator once inflation has
// consumed it, dropping the alias into it
func (c *Conn) releaseComp() {
	if c.readCompRef != nil {
		pool.PutMid(c.readCompRef)
		c.readCompRef = nil
		c.readCompBuf = nil
	}
}

// collectCompressed reads the full compressed payload across continuation frames.
// The independent wire budget bounds accumulation before inflation.
func (c *Conn) collectCompressed() ([]byte, error) {
	buf := c.startCompBuf(satReadLimit(c.compressedReadLimit.Load()))
	for {
		// Reload the mutable budget while collecting, including after the final read
		limit := satReadLimit(c.compressedReadLimit.Load())
		if c.readMsgCount > math.MaxInt || (limit > 0 && c.readMsgCount > int64(limit)) {
			_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
			c.readCompBuf = nil
			return nil, c.fatalReadError(errReadLimit)
		}
		if c.readRemaining == 0 {
			if c.readFinal {
				break
			}
			if err := c.advanceFrame(); err != nil {
				c.readCompBuf = buf
				return nil, err
			}
			continue
		}
		chunk := c.readRemaining
		if chunk > maxReadAheadAlloc {
			chunk = maxReadAheadAlloc
		}
		off := len(buf)
		end := off + int(chunk)
		if end > cap(buf) || (limit > 0 && cap(buf) > limit) {
			capacity := growCompCap(end)
			if limit > 0 && capacity > limit {
				capacity = limit
			}
			grown := make([]byte, end, capacity)
			copy(grown, buf)
			c.releaseComp()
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
	c.readCompBuf = buf
	c.readCompHint = len(buf)
	return buf, nil
}

// growCompCap returns the smallest power of two >= max(need, 512), used to size
// the compressed-read accumulator
func growCompCap(need int) int {
	n := 512
	for n < need {
		if n > math.MaxInt/2 {
			return math.MaxInt
		}
		n *= 2
	}
	return n
}

// inflateMessage collects and decompresses the current compressed message. On a
// too-large result it sends Close (MessageTooBig), on any other inflate failure
// Close (ProtocolError). Text is UTF-8-validated, sending Close (InvalidPayload) on
// failure. Each failure path returns a fatal read error
func (c *Conn) inflateMessage() ([]byte, error) {
	comp, err := c.collectCompressed()
	if err != nil {
		c.releaseComp()
		return nil, err
	}
	out, err := c.decompress(comp)
	// The compressed bytes are dead once inflation has read them
	c.releaseComp()
	return c.checkInflatedMessage(out, err)
}

// inflateMessageInto decodes into caller-owned storage without retaining it
func (c *Conn) inflateMessageInto(dst []byte) ([]byte, error) {
	comp, err := c.collectCompressed()
	if err != nil {
		c.releaseComp()
		return nil, err
	}
	out, err := c.flatePool.Decompress(dst[:0], comp, c.decompressCap())
	c.releaseComp()
	return c.checkInflatedMessage(out, err)
}

// checkInflatedMessage applies the shared error and text-validation rules
func (c *Conn) checkInflatedMessage(out []byte, err error) ([]byte, error) {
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
			// Return any internal inflate buffer before latching the fatal read error
			c.releaseInflated()
			return nil, c.fatalReadError(errInvalidUTF8)
		}
	}
	return out, nil
}

// readInflatedRead drains the current compressed message via io.Reader: the first
// call inflates and caches the whole message, later calls copy from the cache,
// and exhaustion resets read state and returns io.EOF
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
		c.endInflated()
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
// messageReader.WriteTo path: inflate and cache as readInflatedRead does, then write
// from the cache. A short or failed write leaves readInflatedPos so a later Read or
// WriteTo resumes. If gen goes stale (w.Write re-entered and superseded the reader),
// the end-of-message resets belong to the new message and are skipped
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
	if gen != c.readerGen {
		return 0, nil
	}
	if c.readInflatedPos >= len(c.readInflated) {
		c.readMsgType = 0
		c.endInflated()
		return 0, nil
	}
	if target, ok := w.(*messageWriter); ok && c.readInflatedRef != nil {
		n := len(c.readInflated)
		if taken, err := target.takeInflated(c); taken {
			if err != nil {
				return 0, err
			}
			c.readMsgType = 0
			c.endInflated()
			return int64(n), nil
		}
	}
	// w.Write is user code and may re-enter the Conn (NextReader plus a partial Read
	// of the next message), which recycles c.readInflated's backing array. Copy each
	// chunk into this pooled scratch and hand w the copy, never the connection-owned
	// slice. Pooled, so drain stays 0-alloc
	scratch := pool.Get(32 << 10)
	defer pool.Put(scratch)
	var total int64
	for {
		// A re-entrant NextReader supersedes this reader, and c.readInflated then
		// belongs to the new message, so re-check staleness every iteration and stop
		// with the prefix delivered so far
		if gen != c.readerGen {
			return total, nil
		}
		start := c.readInflatedPos
		if start >= len(c.readInflated) {
			break
		}
		chunk := c.readInflated[start:]
		if len(chunk) > len(*scratch) {
			chunk = chunk[:len(*scratch)]
		}
		buf := (*scratch)[:len(chunk)]
		copy(buf, chunk)
		n, err := w.Write(buf)
		total += int64(n)
		// Advance the offset only while this reader is still current, so a re-entrant
		// write cannot clobber the next message's inflate offset
		if gen == c.readerGen {
			c.readInflatedPos = start + n
		}
		if err != nil {
			return total, err
		}
		if n < len(buf) {
			return total, io.ErrShortWrite
		}
	}
	if gen != c.readerGen {
		return total, nil
	}
	c.readMsgType = 0
	c.endInflated()
	return total, nil
}
