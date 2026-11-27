package maws

import (
	"errors"
	"io"
	"net"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

var (
	errBadMessageType = errors.New("ws: bad message type")
	errWriteClosed    = errors.New("ws: writer closed")
)

// writevThreshold is the message size at or above which the server prefers a
// vectored write (header and payload as separate buffers) over a contiguous copy
const writevThreshold = 32 << 10

// frameWriter is implemented by connections that can write a frame's header and
// payload as separate buffers (e.g. via writev), avoiding a header+payload concat
type frameWriter interface {
	writeFrame(header, payload []byte) (int, error)
}

// dataOpcode maps a MessageType to its wire opcode, rejecting non-data types
func dataOpcode(typ MessageType) (frame.Opcode, error) {
	switch typ {
	case Text:
		return frame.OpText, nil
	case Binary:
		return frame.OpBinary, nil
	}
	return 0, errBadMessageType
}

// encodeHeaderInto encodes h right-aligned within the first frame.MaxHeaderSize
// bytes of buf, so the header (2-14 bytes) sits immediately before a payload
// stored at buf[frame.MaxHeaderSize:] and the frame is one contiguous slice. It
// returns the start offset of the encoded header
func encodeHeaderInto(buf []byte, h frame.Header) (int, error) {
	var hdr [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hdr[:], h)
	if err != nil {
		return 0, err
	}
	start := frame.MaxHeaderSize - n
	copy(buf[start:frame.MaxHeaderSize], hdr[:n])
	return start, nil
}

// WriteMessage writes data as a single complete WebSocket message of the given
// type, finalizing any open streaming writer first. Negotiated compression is
// used only when it shrinks the payload. The call is serialized with other writes
// and does not retain data after returning. Engine writes may remain queued.
// Transport write errors are terminal (see [Conn]).
func (c *Conn) WriteMessage(typ MessageType, data []byte) error {
	op, err := dataOpcode(typ)
	if err != nil {
		return err
	}
	c.lock()
	defer c.unlock()
	if err := c.closeOpenWriterLocked(); err != nil {
		return err
	}
	if err := c.checkWritable(); err != nil {
		return err
	}
	return c.writeMessageLocked(op, data)
}

// writeMessageLocked compresses data when negotiated and it shrinks, then writes
// one FIN frame. The caller holds the write lock with no writer open.
func (c *Conn) writeMessageLocked(op frame.Opcode, data []byte) error {
	rsv1 := false
	// rawLen is the uncompressed length, used to pick the write strategy
	rawLen := len(data)
	if c.shouldCompressData(op, len(data)) {
		comp, cerr := c.compress(data)
		if cerr != nil {
			return cerr
		}
		// Compression is a per-message choice (RFC 7692): when deflate did not
		// shrink the payload, send it raw with RSV1 clear and the peer reads an
		// ordinary uncompressed message. Safe only because maws always negotiates
		// no_context_takeover in both directions, so no compression window carries
		// across messages. If context takeover is ever negotiated, the skip must
		// be disabled for takeover connections
		if len(comp) < rawLen {
			data = comp
			rsv1 = true
		} else {
			c.releaseWriteComp()
		}
	}
	err := c.writeDataFrameLocked(op, data, rsv1, rawLen)
	if rsv1 {
		c.releaseWriteComp()
	}
	return err
}

// releaseWriteComp recycles the whole-message compression output: a pooled
// buffer is returned and its aliases dropped, an inline buffer is kept unless
// it grew past the peak threshold
func (c *Conn) releaseWriteComp() {
	if c.writeCompRef != nil {
		pool.PutMid(c.writeCompRef)
		c.writeCompRef = nil
		c.writeCompBuf = nil
	} else {
		c.writeCompBuf = shrinkPeakComp(c.writeCompBuf)
	}
}

// writeDataFrameLocked emits a single FIN data frame with the given opcode and
// RSV1 bit. rawLen is the uncompressed size, used only to choose the write
// strategy. Clients mask the payload. The caller must hold the write lock
func (c *Conn) writeDataFrameLocked(op frame.Opcode, data []byte, rsv1 bool, rawLen int) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, RSV1: rsv1, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}

	// Server-side large messages: send header and (unmasked) payload separately
	// to avoid copying the payload into one contiguous buffer
	if c.isServer && rawLen >= writevThreshold {
		if fw, ok := c.conn.(frameWriter); ok {
			hn, err := frame.EncodeHeader(c.wscratch[:frame.MaxHeaderSize], h)
			if err != nil {
				return err
			}
			if _, werr := fw.writeFrame(c.wscratch[:hn], data); werr != nil {
				c.writeErr = werr
				c.stopControl()
				return werr
			}
			return nil
		}
		// Non-frameWriter transport (hijacked *net.TCPConn, *tls.Conn, or *prefixConn):
		// vectored write via net.Buffers - one writev on *net.TCPConn, sequential Writes
		// elsewhere, either way no payload concat. connRead is non-nil here (Engine conns
		// took the frameWriter path), guarded defensively
		if c.connRead != nil {
			hn, err := frame.EncodeHeader(c.wscratch[:frame.MaxHeaderSize], h)
			if err != nil {
				return err
			}
			// Rebuild net.Buffers each call: WriteTo advances/nils the slice, but
			// the backing array never reallocates -> 0 alloc
			c.wvec[0] = c.wscratch[:hn]
			c.wvec[1] = data
			c.wbufs = net.Buffers(c.wvec[:])
			if _, werr := c.wbufs.WriteTo(c.conn); werr != nil {
				c.wvec = [2][]byte{}
				c.wbufs = nil
				c.writeErr = werr
				c.stopControl()
				return werr
			}
			return nil
		}
	}

	// Build header+payload in one buffer: inline scratch if it fits, else a
	// pooled buffer sized to the exact need
	var buf []byte
	if need := frame.MaxHeaderSize + len(data); need <= len(c.wscratch) && len(data) < writevThreshold {
		buf = c.wscratch[:]
	} else {
		bufp := pool.Get(need)
		defer pool.Put(bufp)
		buf = *bufp
	}

	hn, err := frame.EncodeHeader(buf[:frame.MaxHeaderSize], h)
	if err != nil {
		return err
	}
	copy(buf[hn:], data)
	if !c.isServer {
		frame.Mask(h.MaskKey, 0, buf[hn:hn+len(data)])
	}
	return c.write(buf[:hn+len(data)])
}

// NextWriter begins a streaming message of the given type and returns an
// [io.WriteCloser] whose writes are appended to it. Closing the writer finalizes
// the message. NextWriter or [Conn.WriteMessage] finalizes any previous writer
// and invalidates its handle. With compression enabled, plaintext is buffered
// until finalization.
func (c *Conn) NextWriter(typ MessageType) (io.WriteCloser, error) {
	op, err := dataOpcode(typ)
	if err != nil {
		return nil, err
	}
	c.lock()
	defer c.unlock()
	if err := c.closeOpenWriterLocked(); err != nil {
		return nil, err
	}
	if err := c.checkWritable(); err != nil {
		return nil, err
	}
	// Bumping the generation invalidates any prior messageWriter handle
	c.writerGen++
	c.writerOpen = true
	c.writerOp = op
	c.writerPos = 0
	c.writerCompress = c.writeDeflate && c.enableWriteCompression && (op == frame.OpText || op == frame.OpBinary)
	if c.writerCompress {
		// Compressed messages accumulate the whole body, then compress on Close
		c.writerCompBuf = c.writerCompBuf[:0]
	} else if c.writeBuf == nil {
		c.writeBuf = make([]byte, frame.MaxHeaderSize+c.writeBufferSize)
	}
	return &messageWriter{c: c, gen: c.writerGen}, nil
}

// Ping sends a ping control frame with the given application data, which must
// not exceed 125 bytes. It does not wait for a pong. Use [Conn.PingContext] to wait.
func (c *Conn) Ping(data []byte) error {
	return c.writeControl(frame.OpPing, data)
}

// closeOpenWriterLocked finalizes the current streaming writer if one is open, a
// no-op otherwise. The caller must hold the write lock
func (c *Conn) closeOpenWriterLocked() error {
	if !c.writerOpen {
		return nil
	}
	c.writerOpen = false
	return c.finishWriterLocked()
}

// finishWriterLocked completes the in-progress streaming message: a compressed
// message is compressed and emitted as one frame, otherwise the buffered bytes
// flush as the final frame. The caller must hold the write lock
func (c *Conn) finishWriterLocked() error {
	if err := c.checkWritable(); err != nil {
		c.abortWriterLocked()
		return err
	}
	if c.writerCompress {
		c.writerCompress = false
		err := c.flushCompressedMessageLocked()
		c.writerCompHint = len(c.writerCompBuf)
		if c.writerCompHint > pool.MaxMid {
			c.writerCompHint = 0
		}
		c.releaseWriterComp()
		return err
	}
	return c.flushWriterFrameLocked(true)
}

func (c *Conn) abortWriterLocked() {
	c.writerOpen = false
	c.writerCompress = false
	c.releaseWriterComp()
}

func (c *Conn) releaseWriterComp() {
	if c.writerCompRef != nil {
		if cap(*c.writerCompRef) < pool.MinMid {
			pool.Put(c.writerCompRef)
		} else {
			pool.PutMid(c.writerCompRef)
		}
		c.writerCompRef = nil
		c.writerCompBuf = nil
	} else {
		c.writerCompBuf = shrinkPeak(c.writerCompBuf)
	}
}

// appendWriterComp borrows shared storage while collecting plaintext
func (c *Conn) appendWriterComp(p []byte) {
	if len(p) > cap(c.writerCompBuf)-len(c.writerCompBuf) {
		need := len(c.writerCompBuf) + len(p)
		if need > peakBufThreshold && c.writerCompHint > need {
			need = c.writerCompHint
		}
		var ref *[]byte
		if need <= peakBufThreshold {
			ref = pool.Get(need)
		} else if need <= pool.MaxMid {
			ref = pool.GetMid(max(need, pool.MinMid))
		}
		if ref != nil {
			buf := (*ref)[:len(c.writerCompBuf)]
			copy(buf, c.writerCompBuf)
			c.releaseWriterComp()
			c.writerCompRef = ref
			c.writerCompBuf = buf
		} else if c.writerCompRef != nil {
			buf := append(c.writerCompBuf, p...)
			c.releaseWriterComp()
			c.writerCompBuf = buf
			return
		}
	}
	c.writerCompBuf = append(c.writerCompBuf, p...)
}

// flushCompressedMessageLocked emits the accumulated streaming body as a single
// FIN frame, compressed when deflate shrank it (an empty body is sent as an
// empty uncompressed frame). The caller must hold the write lock
func (c *Conn) flushCompressedMessageLocked() error {
	body := c.writerCompBuf
	if len(body) == 0 {
		return c.writeDataFrameLocked(c.writerOp, nil, false, 0)
	}
	comp, err := c.compress(body)
	if err != nil {
		return err
	}
	// Same per-message skip as WriteMessage: a body that deflate did not shrink
	// goes out raw with RSV1 clear (safe because no_context_takeover is always
	// negotiated). writeDataFrameLocked fully consumes body before returning, so
	// aliasing writerCompBuf is fine
	if len(comp) >= len(body) {
		c.releaseWriteComp()
		return c.writeDataFrameLocked(c.writerOp, body, false, len(body))
	}
	werr := c.writeDataFrameLocked(c.writerOp, comp, true, len(body))
	c.releaseWriteComp()
	return werr
}

// flushWriterFrameLocked writes the bytes buffered in writeBuf as one frame with
// FIN set to final. Clients mask in place. After the first frame the opcode
// switches to continuation. The caller must hold the write lock
func (c *Conn) flushWriterFrameLocked(final bool) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: final, Opcode: c.writerOp, Length: int64(c.writerPos)}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
		frame.Mask(h.MaskKey, 0, c.writeBuf[frame.MaxHeaderSize:frame.MaxHeaderSize+c.writerPos])
	}
	start, err := encodeHeaderInto(c.writeBuf, h)
	if err != nil {
		return err
	}
	if err := c.write(c.writeBuf[start : frame.MaxHeaderSize+c.writerPos]); err != nil {
		return err
	}
	c.writerOp = frame.OpContinuation
	c.writerPos = 0
	return nil
}

// messageWriter is the io.WriteCloser handle returned by NextWriter for a single
// streaming message
type messageWriter struct {
	c   *Conn
	gen uint64 // captured at creation, for staleness checks
}

// valid reports whether this handle still refers to the current open writer
func (w *messageWriter) valid() bool {
	return w.c.writerOpen && w.gen == w.c.writerGen
}

// Write appends p to the message: buffered until Close for a compressed message,
// otherwise copied into the framing buffer (emitting non-final frames as it
// fills). Returns errWriteClosed if the writer is no longer valid
func (w *messageWriter) Write(p []byte) (int, error) {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return 0, errWriteClosed
	}
	if err := c.checkWritable(); err != nil {
		c.abortWriterLocked()
		return 0, err
	}
	if c.writerCompress {
		c.appendWriterComp(p)
		return len(p), nil
	}
	total := len(p)
	for {
		n := copy(c.writeBuf[frame.MaxHeaderSize+c.writerPos:], p)
		c.writerPos += n
		p = p[n:]
		if len(p) == 0 {
			return total, nil
		}
		// Buffer full, input remains: flush a non-final frame and continue
		if err := c.flushWriterFrameLocked(false); err != nil {
			return total - len(p), err
		}
	}
}

// Close finalizes the message, sending the final frame (compressing first if
// applicable). The handle is invalid afterward. Returns errWriteClosed if the
// writer was already closed or superseded
func (w *messageWriter) Close() error {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return errWriteClosed
	}
	c.writerOpen = false
	return c.finishWriterLocked()
}

// takeInflated moves a complete mid-tier message into an empty compressed writer.
// The read side owns src exclusively. No transport or codec callbacks run here.
func (w *messageWriter) takeInflated(src *Conn) (bool, error) {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return true, errWriteClosed
	}
	if !c.writerCompress || len(c.writerCompBuf) != 0 || src.readInflatedPos != 0 || src.readInflatedRef == nil ||
		cap(*src.readInflatedRef) < pool.MinMid {
		return false, nil
	}
	if err := c.checkWritable(); err != nil {
		c.abortWriterLocked()
		return true, err
	}
	c.releaseWriterComp()
	c.writerCompBuf, c.writerCompRef = src.readInflated, src.readInflatedRef
	src.readInflated, src.readInflatedRef = nil, nil
	return true, nil
}
