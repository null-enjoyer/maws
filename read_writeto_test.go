package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// errSinkFull is the destination failure injected by failAfterWriter.
var errSinkFull = errors.New("sink full")

// failAfterWriter accepts up to limit bytes, then fails mid-write, recording
// everything it accepted.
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

// shortWriter reports one byte fewer than it was given, without an error.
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

// TestWriteToDrainsMessages drains whole messages through WriteTo across the
// buffered (peek) path, the pooled large-frame path, and fragment boundaries,
// and checks the reader state resets cleanly for the following message.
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

// TestWriteToAfterPartialRead resumes a partially Read message via WriteTo; the
// split is deliberately not a multiple of four so the rolling mask offset must
// carry from Read into WriteTo.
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

// TestWriteToDestinationError checks the io.Copy-equivalent contract when the
// destination fails mid-message: WriteTo surfaces the sink's error, everything
// it wrote is a correctly unmasked prefix of the payload, a resumed Read yields
// a correctly unmasked suffix (never re-unmasking bytes WriteTo consumed), and
// the connection stays framed so the next message arrives intact.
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

// TestWriteToShortWrite pins the io.WriterTo contract for a destination that
// under-reports without an error: WriteTo must return io.ErrShortWrite.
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

// TestWriteToStaleReader pins the stale-handle behavior: a reader superseded by
// NextReader must report (0, nil) — end of data, not an error — and must not
// disturb the message owned by the newer reader.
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

// TestWriteToCompressedResume drains a permessage-deflate message through
// WriteTo with a failing destination, then finishes it with Read: the two
// pieces must reassemble the inflated payload exactly, and the message state
// must reset so a following compressed message decodes intact.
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
