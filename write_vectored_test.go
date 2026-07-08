package maws

import (
	"bufio"
	"bytes"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// recordingConn is a non-frameWriter server transport that captures each Write it
// receives; not implementing buffersWriter forces net.Buffers.WriteTo into
// sequential Writes, so the test sees header and payload as two distinct buffers.
type recordingConn struct {
	nopConn
	writes [][]byte
}

func (rc *recordingConn) Write(p []byte) (int, error) {
	rc.writes = append(rc.writes, p)
	return len(p), nil
}

// TestServerLargeWriteUsesVectoredNoCopy: a >= writevThreshold message on a
// non-frameWriter server transport must be emitted via net.Buffers with the
// payload sent by reference, not copied through a pooled buffer.
func TestServerLargeWriteUsesVectoredNoCopy(t *testing.T) {
	rc := &recordingConn{}
	c := newConn(rc, bufio.NewReader(nopConn{}), true, connOpts{maxMessageSize: defaultMaxMessageSize})

	data := makePayload(writevThreshold)
	if err := c.WriteMessage(Binary, data); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}

	if len(rc.writes) != 2 {
		t.Fatalf("got %d writes, want 2 (header + payload via net.Buffers)", len(rc.writes))
	}
	// Pointer identity proves the payload aliases the caller's data (zero-copy).
	if &rc.writes[1][0] != &data[0] {
		t.Fatal("payload was copied; the writev fallback must send data by reference")
	}

	full := append(append([]byte(nil), rc.writes[0]...), rc.writes[1]...)
	h, payload := readFrame(t, bufio.NewReader(bytes.NewReader(full)))
	if !h.FIN || h.Opcode != frame.OpBinary || h.Masked {
		t.Fatalf("bad header: %+v", h)
	}
	if !bytes.Equal(payload, data) {
		t.Fatal("payload mismatch after vectored write")
	}
}
