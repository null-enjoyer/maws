package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

var errSinkFull = errors.New("sink full")

// failAfterWriter accepts up to limit bytes, then fails mid-write, recording what it accepted
type failAfterWriter struct {
	limit int
	buf   bytes.Buffer
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	if w.buf.Len()+len(p) > w.limit {
		n := w.limit - w.buf.Len()
		w.buf.Write(p[:n])
		return n, errSinkFull
	}
	w.buf.Write(p)
	return len(p), nil
}

// shortWriter reports one byte fewer than it was given, without an error
type shortWriter struct{ buf bytes.Buffer }

func (w *shortWriter) Write(p []byte) (int, error) {
	if len(p) > 1 {
		w.buf.Write(p[:len(p)-1])
		return len(p) - 1, nil
	}
	w.buf.Write(p)
	return len(p), nil
}

func writeToDrain(t *testing.T, c *Conn) []byte {
	t.Helper()
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	var buf bytes.Buffer
	n, err := r.(io.WriterTo).WriteTo(&buf)
	if err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if n != int64(buf.Len()) {
		t.Fatalf("WriteTo n = %d, wrote %d", n, buf.Len())
	}
	return buf.Bytes()
}

// TestWriteToDrainsMessages drains whole messages through WriteTo across the peek path, the pooled large-frame path, and fragment boundaries
func TestWriteToDrainsMessages(t *testing.T) {
	for _, size := range []int{0, 64, 4096, 262144} {
		payload := makePayload(size)
		c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
		for i := 0; i < 2; i++ {
			if got := writeToDrain(t, c); !bytes.Equal(got, payload) {
				t.Fatalf("size %d msg %d: drained %d bytes, mismatch", size, i, len(got))
			}
		}
	}

	payload := makePayload(10000)
	c := newReadConn(cat(
		frameBytes(false, frame.OpBinary, true, payload[:3001]),
		frameBytes(true, frame.OpContinuation, true, payload[3001:]),
	))
	for i := 0; i < 2; i++ {
		if got := writeToDrain(t, c); !bytes.Equal(got, payload) {
			t.Fatalf("fragmented msg %d: drained %d bytes, mismatch", i, len(got))
		}
	}
}

// TestWriteToAfterPartialRead resumes a partially Read message via WriteTo - the split is not a multiple of four so the rolling mask offset must carry from Read into WriteTo
func TestWriteToAfterPartialRead(t *testing.T) {
	payload := makePayload(8192)
	c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	head := make([]byte, 101)
	if _, err := io.ReadFull(r, head); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	var buf bytes.Buffer
	n, err := r.(io.WriterTo).WriteTo(&buf)
	if err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if n != int64(len(payload)-len(head)) {
		t.Fatalf("WriteTo n = %d, want %d", n, len(payload)-len(head))
	}
	if got := append(head, buf.Bytes()...); !bytes.Equal(got, payload) {
		t.Fatalf("Read+WriteTo reassembly mismatch")
	}
}

// TestWriteToDestinationError: a sink failing mid-message surfaces its error, the written bytes are an unmasked prefix, a resumed Read yields the unmasked suffix (no double-unmask), and the next message arrives intact
func TestWriteToDestinationError(t *testing.T) {
	payload := makePayload(8192)
	c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	fw := &failAfterWriter{limit: 1000}
	n, err := r.(io.WriterTo).WriteTo(fw)
	if err != errSinkFull {
		t.Fatalf("WriteTo err = %v, want errSinkFull", err)
	}
	if n != int64(fw.buf.Len()) {
		t.Fatalf("WriteTo n = %d, sink got %d", n, fw.buf.Len())
	}
	if !bytes.Equal(fw.buf.Bytes(), payload[:fw.buf.Len()]) {
		t.Fatalf("written bytes are not a payload prefix")
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll after failed WriteTo: %v", err)
	}
	if !bytes.Equal(rest, payload[len(payload)-len(rest):]) {
		t.Fatalf("resumed Read is not a payload suffix (double unmask?)")
	}
	if got := writeToDrain(t, c); !bytes.Equal(got, payload) {
		t.Fatalf("next message corrupted after destination error")
	}
}

// TestWriteToShortWrite: a destination that under-reports without an error must make WriteTo return io.ErrShortWrite
func TestWriteToShortWrite(t *testing.T) {
	payload := makePayload(4096)
	c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	sw := &shortWriter{}
	n, err := r.(io.WriterTo).WriteTo(sw)
	if err != io.ErrShortWrite {
		t.Fatalf("WriteTo err = %v, want io.ErrShortWrite", err)
	}
	if n != int64(sw.buf.Len()) {
		t.Fatalf("WriteTo n = %d, sink got %d", n, sw.buf.Len())
	}
}

// reentrantWriter re-enters via NextReader on its reenterAt-th Write, recording everything offered first since re-entry may refill the bufio buffer backing p
type reentrantWriter struct {
	c         *Conn
	reenterAt int
	calls     int
	buf       bytes.Buffer
	r2        io.Reader
	err       error
}

func (w *reentrantWriter) Write(p []byte) (int, error) {
	w.calls++
	w.buf.Write(p)
	if w.calls == w.reenterAt {
		_, r, err := w.c.NextReader()
		w.r2, w.err = r, err
	}
	return len(p), nil
}

// TestWriteToReentrantDestination: on re-entry mid-drain WriteTo must stop at the staleness boundary, not splice the superseding message's frames into the old sink, and the sink's reader must see its own message intact (reenterAt 1 = peek path, 2 = pooled scratch path)
func TestWriteToReentrantDestination(t *testing.T) {
	payload := makePayload(8192)
	for _, reenterAt := range []int{1, 2} {
		c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
		_, r, err := c.NextReader()
		if err != nil {
			t.Fatalf("reenterAt %d: NextReader: %v", reenterAt, err)
		}
		rw := &reentrantWriter{c: c, reenterAt: reenterAt}
		n, err := r.(io.WriterTo).WriteTo(rw)
		if err != nil {
			t.Fatalf("reenterAt %d: WriteTo err = %v", reenterAt, err)
		}
		if rw.err != nil {
			t.Fatalf("reenterAt %d: re-entrant NextReader: %v", reenterAt, rw.err)
		}
		if n != int64(rw.buf.Len()) {
			t.Fatalf("reenterAt %d: WriteTo n = %d, sink got %d", reenterAt, n, rw.buf.Len())
		}
		if !bytes.Equal(rw.buf.Bytes(), payload[:n]) {
			t.Fatalf("reenterAt %d: sink bytes are not a payload prefix", reenterAt)
		}
		got, err := io.ReadAll(rw.r2)
		if err != nil {
			t.Fatalf("reenterAt %d: draining superseding reader: %v", reenterAt, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("reenterAt %d: superseding message corrupted (%d bytes)", reenterAt, len(got))
		}
	}
}

// TestWriteToCompressedReentrantDestination is the compressed-path analogue: on re-entry mid-drain WriteTo stops at the staleness boundary and delivers a prefix rather than clobber the message the re-entrant NextReader opened
func TestWriteToCompressedReentrantDestination(t *testing.T) {
	orig := bytes.Repeat([]byte("compressible payload "), 3000)
	comp := deflateBody(t, orig)
	stream := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes()
	lr := &loopReader{data: stream}
	c := newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	rw := &reentrantWriter{c: c, reenterAt: 1}
	n, err := r.(io.WriterTo).WriteTo(rw)
	if err != nil {
		t.Fatalf("WriteTo err = %v", err)
	}
	if rw.err != nil {
		t.Fatalf("re-entrant NextReader: %v", rw.err)
	}
	if n != int64(rw.buf.Len()) {
		t.Fatalf("WriteTo n = %d, sink got %d", n, rw.buf.Len())
	}
	if !bytes.Equal(rw.buf.Bytes(), orig[:n]) {
		t.Fatalf("sink bytes are not a payload prefix")
	}
	got, err := io.ReadAll(rw.r2)
	if err != nil {
		t.Fatalf("draining superseding reader: %v", err)
	}
	if !bytes.Equal(got, orig) {
		t.Fatalf("superseding compressed message corrupted (%d bytes)", len(got))
	}
}

// reentrantReadingWriter opens the next message and partially reads it inside its first Write, forcing that message to inflate and advance its read offset before the outer write returns
type reentrantReadingWriter struct {
	c     *Conn
	calls int
	buf   bytes.Buffer
	r2    io.Reader
	head  []byte
	err   error
}

func (w *reentrantReadingWriter) Write(p []byte) (int, error) {
	w.calls++
	w.buf.Write(p)
	if w.calls == 1 {
		_, r, err := w.c.NextReader()
		if err != nil {
			w.err = err
			return len(p), nil
		}
		w.r2 = r
		head := make([]byte, 10)
		m, err := io.ReadFull(r, head)
		w.head = append([]byte(nil), head[:m]...)
		if err != nil {
			w.err = err
		}
	}
	return len(p), nil
}

// TestWriteToCompressedReentrantPartialRead: the re-entrant sink opens and partially reads the next compressed message inside Write, so the outer writeInflatedTo must deliver a prefix without adding its write length onto the superseding message's advanced offset
func TestWriteToCompressedReentrantPartialRead(t *testing.T) {
	orig := bytes.Repeat([]byte("compressible payload "), 3000)
	comp := deflateBody(t, orig)
	stream := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes()
	lr := &loopReader{data: stream}
	c := newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	rw := &reentrantReadingWriter{c: c}
	n, err := r.(io.WriterTo).WriteTo(rw)
	if err != nil {
		t.Fatalf("WriteTo err = %v", err)
	}
	if rw.err != nil {
		t.Fatalf("re-entrant read: %v", rw.err)
	}
	if n != int64(rw.buf.Len()) {
		t.Fatalf("WriteTo n = %d, sink got %d", n, rw.buf.Len())
	}
	if !bytes.Equal(rw.buf.Bytes(), orig[:n]) {
		t.Fatalf("sink bytes are not a payload prefix")
	}
	rest, err := io.ReadAll(rw.r2)
	if err != nil {
		t.Fatalf("draining superseding reader: %v", err)
	}
	got := append(append([]byte(nil), rw.head...), rest...)
	if !bytes.Equal(got, orig) {
		t.Fatalf("superseding message corrupted: got %d bytes, want %d", len(got), len(orig))
	}
}

// panicWriter records the size it was offered, then panics
type panicWriter struct{ offered int }

func (w *panicWriter) Write(p []byte) (int, error) {
	w.offered = len(p)
	panic("sink panic")
}

// TestWriteToPanickingDestination: a sink panicking mid-write counts the offered chunk as consumed, so an app that recovers and resumes Read sees exactly the unconsumed suffix (no re-unmasked replay) and the next message is intact
func TestWriteToPanickingDestination(t *testing.T) {
	payload := makePayload(8192)
	c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	pw := &panicWriter{}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic did not propagate through WriteTo")
			}
		}()
		_, _ = r.(io.WriterTo).WriteTo(pw)
	}()
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll after panic: %v", err)
	}
	if len(rest) != len(payload)-pw.offered {
		t.Fatalf("resumed Read got %d bytes, want %d", len(rest), len(payload)-pw.offered)
	}
	if !bytes.Equal(rest, payload[pw.offered:]) {
		t.Fatalf("resumed Read is not the exact unconsumed suffix (double unmask?)")
	}
	if got := writeToDrain(t, c); !bytes.Equal(got, payload) {
		t.Fatalf("next message corrupted after destination panic")
	}
}

// TestWriteToStaleReader: a reader superseded by NextReader must report (0, nil), not an error, and must not disturb the newer reader's message
func TestWriteToStaleReader(t *testing.T) {
	payload := makePayload(64)
	c := newReadConn(frameBytes(true, frame.OpBinary, true, payload))
	_, r1, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	_, r2, err := c.NextReader()
	if err != nil {
		t.Fatalf("second NextReader: %v", err)
	}
	n, err := r1.(io.WriterTo).WriteTo(io.Discard)
	if n != 0 || err != nil {
		t.Fatalf("stale WriteTo = (%d, %v), want (0, nil)", n, err)
	}
	var buf bytes.Buffer
	if _, err := r2.(io.WriterTo).WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), payload) {
		t.Fatalf("current reader drained %d bytes, mismatch", buf.Len())
	}
}

// TestWriteToCompressedResume drains a deflate message through WriteTo with a failing sink then finishes with Read: the pieces must reassemble the inflated payload and state must reset so the next compressed message decodes
func TestWriteToCompressedResume(t *testing.T) {
	orig := bytes.Repeat([]byte("compressible payload "), 3000)
	comp := deflateBody(t, orig)
	stream := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes()
	lr := &loopReader{data: stream}
	c := newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	fw := &failAfterWriter{limit: 1000}
	n, err := r.(io.WriterTo).WriteTo(fw)
	if err != errSinkFull {
		t.Fatalf("WriteTo err = %v, want errSinkFull", err)
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if got := append(fw.buf.Bytes(), rest...); int64(len(got)) != n+int64(len(rest)) || !bytes.Equal(got, orig) {
		t.Fatalf("compressed WriteTo+Read reassembly mismatch (%d bytes)", len(got))
	}
	if got := writeToDrain(t, c); !bytes.Equal(got, orig) {
		t.Fatalf("next compressed message corrupted")
	}
}

func TestWriteToLargeBufferedWindow(t *testing.T) {
	data := bytes.Repeat([]byte("abcd"), 20000)
	wire := df{fin: true, masked: true, opcode: 2, payload: data}.bytes()
	tr := &replayConn{rd: bytes.NewReader(wire)}
	c := newConn(tr, bufio.NewReaderSize(tr, len(wire)), true, connOpts{})
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	if n, err := io.Copy(&dst, r); err != nil || n != int64(len(data)) || !bytes.Equal(dst.Bytes(), data) {
		t.Fatalf("large buffered copy: %d %v", n, err)
	}
	if n, err := io.Copy(&dst, r); n != 0 || err != nil {
		t.Fatalf("second copy: %d %v", n, err)
	}
	if _, err := r.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("read after copy: %v", err)
	}
}
