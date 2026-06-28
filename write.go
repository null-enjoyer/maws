package maws

import (
	"errors"
	"io"
	"net"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

var (
	// errBadMessageType is returned when a write is requested for a MessageType
	// that is not a data type (Text or Binary).
	errBadMessageType = errors.New("ws: bad message type")
	// errWriteClosed is returned by a streaming writer whose message has already
	// been finalized or superseded by a newer writer.
	errWriteClosed = errors.New("ws: writer closed")
)

// writevThreshold is the message size at or above which the server prefers a
// vectored write (header and payload as separate buffers) to avoid copying the
// payload into a single contiguous frame buffer.
const writevThreshold = 32 << 10

// frameWriter is implemented by underlying connections that can write a frame's
// header and payload as separate buffers (e.g. via writev), letting large
// payloads be sent without first concatenating them with the header.
type frameWriter interface {
	// writeFrame writes header followed by payload as a single frame, returning
	// the total number of bytes written.
	writeFrame(header, payload []byte) (int, error)
}

// dataOpcode maps a public MessageType to its wire opcode, rejecting any value
// that is not a data message type.
func dataOpcode(typ MessageType) (frame.Opcode, error) {
	switch typ {
	case Text:
		return frame.OpText, nil
	case Binary:
		return frame.OpBinary, nil
	}
	return 0, errBadMessageType
}

// encodeHeaderInto encodes h and writes it right-aligned within the first
// frame.MaxHeaderSize bytes of buf. Because actual headers are 2-14 bytes,
// right-aligning lets the header sit immediately before a payload already stored
// at buf[frame.MaxHeaderSize:], so the frame can be written from a single
// contiguous slice. It returns the start offset of the encoded header.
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
// type. It finalizes any open streaming writer first, then transmits one FIN
// frame. When permessage-deflate is negotiated and enabled, the payload is
// compressed and the RSV1 bit is set. The call is serialized with other writes
// on the connection.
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
	rsv1 := false
	// rawLen records the uncompressed length so the frame-writer path can decide
	// on vectored I/O based on the original message size.
	rawLen := len(data)
	if c.shouldCompressData(op, len(data)) {
		comp, cerr := c.compress(data)
		if cerr != nil {
			return cerr
		}
		data = comp
		rsv1 = true
	}
	err = c.writeDataFrameLocked(op, data, rsv1, rawLen)
	if rsv1 {
		// Release or recycle the compression scratch: a pooled mid buffer goes
		// back to the pool, otherwise shrink the inline buffer if it grew large.
		if c.writeCompRef != nil {
			pool.PutMid(c.writeCompRef)
			c.writeCompRef = nil
			c.writeCompBuf = nil
		} else {
			c.writeCompBuf = shrinkPeakComp(c.writeCompBuf)
		}
	}
	return err
}

// writeDataFrameLocked emits a single FIN data frame carrying data with the
// given opcode and RSV1 (compression) bit. rawLen is the uncompressed payload
// size, used only to choose the write strategy. Clients mask the payload.
//
// The caller must hold the write lock.
func (c *Conn) writeDataFrameLocked(op frame.Opcode, data []byte, rsv1 bool, rawLen int) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, RSV1: rsv1, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}

	// Server-side large messages: if the transport supports vectored writes,
	// send the header and (unmasked) payload separately to avoid copying the
	// payload into one contiguous buffer.
	if c.isServer && rawLen >= writevThreshold {
		if fw, ok := c.conn.(frameWriter); ok {
			hn, err := frame.EncodeHeader(c.wscratch[:frame.MaxHeaderSize], h)
			if err != nil {
				return err
			}
			if _, werr := fw.writeFrame(c.wscratch[:hn], data); werr != nil {
				c.writeErr = werr
				return werr
			}
			return nil
		}
		// The transport is not a frameWriter (the common maws-Conn case: a
		// hijacked *net.TCPConn, *tls.Conn, or *prefixConn). Fall back to a
		// vectored write of header+payload via net.Buffers: on *net.TCPConn this
		// is one writev syscall with no payload copy; on other transports it
		// degrades to sequential Writes, still without concatenating the payload.
		// WriteTo runs synchronously under the write lock, so referencing
		// c.wscratch and data (server frames are unmasked) stays valid for the
		// duration of the call. connRead is non-nil on every conn that reaches
		// this branch (Engine conns took the frameWriter path); guard defensively.
		if c.connRead != nil {
			hn, err := frame.EncodeHeader(c.wscratch[:frame.MaxHeaderSize], h)
			if err != nil {
				return err
			}
			// Rebuild the net.Buffers header over the stable backing array each
			// call: WriteTo consumes (advances/nils) the slice, so the value must
			// not be retained, but the array itself never reallocates -> 0 alloc.
			c.wvec[0] = c.wscratch[:hn]
			c.wvec[1] = data
			c.wbufs = net.Buffers(c.wvec[:])
			if _, werr := c.wbufs.WriteTo(c.conn); werr != nil {
				c.writeErr = werr
				return werr
			}
			return nil
		}
	}

	// Otherwise build header+payload in one buffer: reuse the inline scratch
	// when it fits, else borrow a pooled buffer sized to the exact need.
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
// io.WriteCloser whose writes are appended to that message. Any previously open
// writer is finalized first. The message is sent as one or more frames and is
// not complete until the returned writer is closed. Only one writer may be open
// at a time; the returned writer is invalidated once another is opened. The call
// is serialized with other writes on the connection.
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
	// Bumping the generation invalidates any prior messageWriter handle.
	c.writerGen++
	c.writerOpen = true
	c.writerOp = op
	c.writerPos = 0
	c.writerCompress = c.writeDeflate && c.enableWriteCompression && (op == frame.OpText || op == frame.OpBinary)
	if c.writerCompress {
		// Compressed messages accumulate the whole body, then compress on Close.
		c.writerCompBuf = c.writerCompBuf[:0]
	} else if c.writeBuf == nil {
		// Uncompressed streaming uses a fixed framing buffer (header + payload).
		c.writeBuf = make([]byte, frame.MaxHeaderSize+c.writeBufferSize)
	}
	return &messageWriter{c: c, gen: c.writerGen}, nil
}

// Ping sends a ping control frame with the given application data, which must
// not exceed 125 bytes.
func (c *Conn) Ping(data []byte) error {
	return c.writeControl(frame.OpPing, data)
}

// closeOpenWriterLocked finalizes the current streaming writer, if one is open,
// so a new message can begin. It is a no-op when no writer is open.
//
// The caller must hold the write lock.
func (c *Conn) closeOpenWriterLocked() error {
	if !c.writerOpen {
		return nil
	}
	c.writerOpen = false
	return c.finishWriterLocked()
}

// finishWriterLocked completes the in-progress streaming message. For a
// compressed message it compresses the accumulated body and emits it as one
// frame; otherwise it flushes the buffered bytes as the final (FIN) frame.
// Buffers that grew large are released back toward their baseline size.
//
// The caller must hold the write lock.
func (c *Conn) finishWriterLocked() error {
	if c.writerCompress {
		c.writerCompress = false
		err := c.flushCompressedMessageLocked()
		c.writerCompBuf = shrinkPeak(c.writerCompBuf)
		return err
	}
	return c.flushWriterFrameLocked(true)
}

// flushCompressedMessageLocked emits the accumulated streaming body as a single
// compressed FIN frame. An empty body is sent as an empty uncompressed frame.
// After writing it releases or shrinks the compression scratch buffers.
//
// The caller must hold the write lock.
func (c *Conn) flushCompressedMessageLocked() error {
	body := c.writerCompBuf
	if len(body) == 0 {
		return c.writeDataFrameLocked(c.writerOp, nil, false, 0)
	}
	comp, err := c.compress(body)
	if err != nil {
		return err
	}
	werr := c.writeDataFrameLocked(c.writerOp, comp, true, len(body))
	if c.writeCompRef != nil {
		pool.PutMid(c.writeCompRef)
		c.writeCompRef = nil
		c.writeCompBuf = nil
	} else {
		c.writeCompBuf = shrinkPeakComp(c.writeCompBuf)
	}
	return werr
}

// flushWriterFrameLocked writes the bytes currently buffered in writeBuf as one
// frame, with the FIN bit set to final. Clients mask the payload in place before
// it is sent. After the first frame the opcode switches to continuation and the
// buffer position resets, so subsequent frames continue the same message.
//
// The caller must hold the write lock.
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
// streaming message.
type messageWriter struct {
	c   *Conn  // owning connection
	gen uint64 // writer generation captured at creation, for staleness checks
}

// valid reports whether this handle still refers to the connection's current
// open writer (i.e. it has not been closed or superseded by a newer writer).
func (w *messageWriter) valid() bool {
	return w.c.writerOpen && w.gen == w.c.writerGen
}

// Write appends p to the message. For a compressed message the bytes are
// buffered until Close. Otherwise they are copied into the framing buffer,
// emitting non-final frames whenever it fills. It returns the number of bytes
// consumed and errWriteClosed if the writer is no longer valid.
func (w *messageWriter) Write(p []byte) (int, error) {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return 0, errWriteClosed
	}
	if c.writerCompress {
		c.writerCompBuf = append(c.writerCompBuf, p...)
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
		// Buffer is full but input remains: flush a non-final frame and continue.
		if err := c.flushWriterFrameLocked(false); err != nil {
			return total - len(p), err
		}
	}
}

// Close finalizes the message, sending the final frame (compressing first if
// applicable). After Close the handle is invalid. It returns errWriteClosed if
// the writer was already closed or superseded.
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
