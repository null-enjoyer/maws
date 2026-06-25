package maws

import (
	"errors"
	"io"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

var (
	errBadMessageType = errors.New("ws: bad message type")
	errWriteClosed    = errors.New("ws: writer closed")
)

const writevThreshold = 32 << 10

type frameWriter interface {
	writeFrame(header, payload []byte) (int, error)
}

func dataOpcode(typ MessageType) (frame.Opcode, error) {
	switch typ {
	case Text:
		return frame.OpText, nil
	case Binary:
		return frame.OpBinary, nil
	}
	return 0, errBadMessageType
}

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

func (c *Conn) writeDataFrameLocked(op frame.Opcode, data []byte, rsv1 bool, rawLen int) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, RSV1: rsv1, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}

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
	}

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
	c.writerGen++
	c.writerOpen = true
	c.writerOp = op
	c.writerPos = 0
	c.writerCompress = c.writeDeflate && c.enableWriteCompression && (op == frame.OpText || op == frame.OpBinary)
	if c.writerCompress {
		c.writerCompBuf = c.writerCompBuf[:0]
	} else if c.writeBuf == nil {
		c.writeBuf = make([]byte, frame.MaxHeaderSize+c.writeBufferSize)
	}
	return &messageWriter{c: c, gen: c.writerGen}, nil
}

func (c *Conn) Ping(data []byte) error {
	return c.writeControl(frame.OpPing, data)
}

func (c *Conn) closeOpenWriterLocked() error {
	if !c.writerOpen {
		return nil
	}
	c.writerOpen = false
	return c.finishWriterLocked()
}

func (c *Conn) finishWriterLocked() error {
	if c.writerCompress {
		c.writerCompress = false
		err := c.flushCompressedMessageLocked()
		c.writerCompBuf = shrinkPeak(c.writerCompBuf)
		return err
	}
	return c.flushWriterFrameLocked(true)
}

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

type messageWriter struct {
	c   *Conn
	gen uint64
}

func (w *messageWriter) valid() bool {
	return w.c.writerOpen && w.gen == w.c.writerGen
}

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
		if err := c.flushWriterFrameLocked(false); err != nil {
			return total - len(p), err
		}
	}
}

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
