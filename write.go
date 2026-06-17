package ws

import (
	"errors"
	"io"

	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/pool"
)

// Write-path sentinel errors.
var (
	// errBadMessageType: a write method was given a value that is not Text or
	// Binary (control frames are not writable through the public surface).
	errBadMessageType = errors.New("ws: bad message type")
	// errWriteClosed: a message writer handle was used after it was closed or
	// superseded by a newer writer.
	errWriteClosed = errors.New("ws: writer closed")
)

// dataOpcode maps a public message type to its wire opcode. Only the two data
// opcodes are writable; ping/pong/close are sent internally (auto-pong, Ping,
// Close), never through WriteMessage/NextWriter.
func dataOpcode(typ MessageType) (frame.Opcode, error) {
	switch typ {
	case Text:
		return frame.OpText, nil
	case Binary:
		return frame.OpBinary, nil
	}
	return 0, errBadMessageType
}

// encodeHeaderInto encodes h so the header ends exactly at offset MaxHeaderSize
// of buf, leaving header and payload (staged from MaxHeaderSize on) contiguous.
// It returns the start offset of the encoded header. The scratch array never
// escapes (EncodeHeader does not retain it), so this is allocation-free.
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

// WriteMessage sends data as a single complete message of the given type. It
// uses single-buffer framing: one pooled buffer sized payload+MaxHeaderSize
// holds the header in front of the payload, emitted in one transport write — no
// fragmentation regardless of size. A server does not mask; a client masks in
// place. Concurrent writers serialize; an open NextWriter is finalized first.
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
	// One buffer holds header (≤MaxHeaderSize) + payload contiguously, so the
	// whole frame goes out in a single syscall. Pooled by size class and
	// returned on the way out — zero steady-state allocation for sizes ≤1 MiB.
	bufp := pool.Get(frame.MaxHeaderSize + len(data))
	defer pool.Put(bufp)
	buf := *bufp

	h := frame.Header{FIN: true, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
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

// NextWriter returns a streaming writer for one message of the given type. The
// writer's Close flushes the final frame. There is at most one open writer per
// connection; opening a new one (or calling WriteMessage) finalizes a still-open
// previous writer as a complete message. The message is fragmented at the write
// buffer's payload capacity (WriteBufferSize), so an arbitrarily large message
// streams out without being buffered whole.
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
	if c.writeBuf == nil {
		// Lazily allocate the per-fragment staging buffer; a connection that only
		// ever calls WriteMessage never pays for it.
		c.writeBuf = make([]byte, frame.MaxHeaderSize+c.writeBufferSize)
	}
	c.writerGen++
	c.writerOpen = true
	c.writerOp = op
	c.writerPos = 0
	return &messageWriter{c: c, gen: c.writerGen}, nil
}

// Ping sends a ping control frame carrying data (≤125 bytes). Incoming pings are
// answered automatically on the read path; this is for application-initiated
// keepalives. Pongs from the peer are ignored.
func (c *Conn) Ping(data []byte) error {
	return c.writeControl(frame.OpPing, data)
}

// closeOpenWriterLocked finalizes a still-open message writer (flushing its
// staged bytes as the message's final frame) so a new writer or WriteMessage
// starts cleanly. Callers must hold mu.
func (c *Conn) closeOpenWriterLocked() error {
	if !c.writerOpen {
		return nil
	}
	c.writerOpen = false
	return c.flushWriterFrameLocked(true)
}

// flushWriterFrameLocked puts the staged writer payload on the wire as one
// frame; final selects FIN. After the first frame the message opcode becomes
// continuation (RFC 6455 §5.4). A server does not mask; a client masks the
// staged payload in place. Callers must hold mu.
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

// messageWriter is the per-message handle returned by NextWriter. It carries the
// generation it was opened for; once the message is finalized (by Close, or by a
// newer writer / WriteMessage) the handle permanently errors.
type messageWriter struct {
	c   *Conn
	gen uint64
}

// valid reports whether this handle still owns the connection's writer state.
// Callers must hold mu.
func (w *messageWriter) valid() bool {
	return w.c.writerOpen && w.gen == w.c.writerGen
}

// Write stages p into the writer's buffer, flushing a non-final fragment of
// exactly the payload capacity whenever the buffer fills with more to write
// (RFC 6455 §5.4). The whole call runs under the write lock, so the staged bytes
// and any fragment flushes are atomic against other writers; a control frame can
// still interleave between separate Write calls.
func (w *messageWriter) Write(p []byte) (int, error) {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return 0, errWriteClosed
	}
	total := len(p)
	for {
		n := copy(c.writeBuf[frame.MaxHeaderSize+c.writerPos:], p)
		c.writerPos += n
		p = p[n:]
		if len(p) == 0 {
			return total, nil
		}
		if err := c.flushWriterFrameLocked(false); err != nil {
			return total - len(p), err
		}
	}
}

// Close flushes the message's final frame. Writes after Close error.
func (w *messageWriter) Close() error {
	c := w.c
	c.lock()
	defer c.unlock()
	if !w.valid() {
		return errWriteClosed
	}
	c.writerOpen = false
	return c.flushWriterFrameLocked(true)
}
