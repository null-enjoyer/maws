package maws

import (
	"bufio"
	"bytes"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// clobberDetectWriter opens and fully drains the following compressed message on
// its first Write, then records the bytes it was handed. The re-entrant drain
// inflates the second message; if writeInflatedTo hands the sink the
// connection-owned inflate buffer, that buffer has already been recycled to hold
// the second message by the time the sink copies it, so the sink would capture
// the second message's tail instead of the first message's
type clobberDetectWriter struct {
	c     *Conn
	calls int
	first []byte
	rest  []byte
	r2    io.Reader
	err   error
}

func (w *clobberDetectWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls == 1 {
		_, r, err := w.c.NextReader()
		if err != nil {
			w.err = err
			return len(p), nil
		}
		w.r2 = r
		w.rest, w.err = io.ReadAll(r)
	}
	// Copy only after the re-entrant drain has had its chance to recycle the
	// inflate buffer backing p
	w.first = append(w.first, p...)
	return len(p), nil
}

// TestWriteToCompressedReentrantContent detects the content clobber the
// reenterAt-only test misses. Two distinct payloads inflate to the same length and
// land in the recycled inflate buffer, so draining the second message overwrites
// the first message's backing array. writeInflatedTo must hand the sink a copy of
// the first message's bytes, so the sink still sees an intact prefix of the first
// message and the superseding reader sees the second message intact
func TestWriteToCompressedReentrantContent(t *testing.T) {
	origA := bytes.Repeat([]byte("alpha payload alpha "), 3150)
	origB := bytes.Repeat([]byte("bravo payload bravo "), 3150)
	if len(origA) != len(origB) {
		t.Fatalf("payloads must inflate to the same length: %d vs %d", len(origA), len(origB))
	}
	stream := cat(
		df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: deflateBody(t, origA)}.bytes(),
		df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: deflateBody(t, origB)}.bytes(),
	)
	lr := &loopReader{data: stream}
	c := newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	_, r, err := c.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	sink := &clobberDetectWriter{c: c}
	n, err := r.(io.WriterTo).WriteTo(sink)
	if err != nil {
		t.Fatalf("WriteTo err = %v", err)
	}
	if sink.err != nil {
		t.Fatalf("re-entrant drain: %v", sink.err)
	}
	if n != int64(len(sink.first)) {
		t.Fatalf("WriteTo n = %d, sink got %d", n, len(sink.first))
	}
	if !bytes.Equal(sink.first, origA[:n]) {
		t.Fatalf("sink bytes are not an intact prefix of the first message (tail clobbered by the second)")
	}
	if n == 0 || n >= int64(len(origA)) {
		t.Fatalf("expected a partial prefix on re-entrancy, got n = %d of %d", n, len(origA))
	}
	if !bytes.Equal(sink.rest, origB) {
		t.Fatalf("superseding message corrupted (%d bytes)", len(sink.rest))
	}
}
