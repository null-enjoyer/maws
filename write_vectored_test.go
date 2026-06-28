package maws

import (
	"bufio"
	"bytes"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// recordingConn is a non-frameWriter server transport that captures each Write
// it receives (it does not implement the unexported buffersWriter, so
// net.Buffers.WriteTo falls back to sequential Writes). This lets the test prove
// the large-message server path sends the header and payload as two distinct
// buffers and never copies the payload into one contiguous frame buffer.
type recordingConn struct {
	nopConn
	writes [][]byte
}

func (rc *recordingConn) Write(p []byte) (int, error) {
	rc.writes = append(rc.writes, p)
	return len(p), nil
}

// TestServerLargeWriteUsesVectoredNoCopy exercises the writev fallback added for
// maws-Conn servers whose transport is not a frameWriter: a >= writevThreshold
// message must be emitted via net.Buffers (header + payload as separate buffers)
// with the payload sent by reference, not copied through a pooled buffer.
func TestServerLargeWriteUsesVectoredNoCopy(t *testing.T) {
	rc := &recordingConn{}
	c := newConn(rc, bufio.NewReader(nopConn{}), true, connOpts{maxMessageSize: defaultMaxMessageSize})

	data := makePayload(writevThreshold)
	if err := c.WriteMessage(Binary, data); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}

	// Vectored fallback: exactly two writes (header, then payload), no concat.
	if len(rc.writes) != 2 {
		t.Fatalf("got %d writes, want 2 (header + payload via net.Buffers)", len(rc.writes))
	}
	// The payload buffer must alias the caller's data: no copy into a pooled
	// frame buffer. Pointer identity of the first element proves zero-copy.
	if &rc.writes[1][0] != &data[0] {
		t.Fatal("payload was copied; the writev fallback must send data by reference")
	}

	// The recorded buffers, concatenated, must decode to the original frame.
	full := append(append([]byte(nil), rc.writes[0]...), rc.writes[1]...)
	h, payload := readFrame(t, bufio.NewReader(bytes.NewReader(full)))
	if !h.FIN || h.Opcode != frame.OpBinary || h.Masked {
		t.Fatalf("bad header: %+v", h)
	}
	if !bytes.Equal(payload, data) {
		t.Fatal("payload mismatch after vectored write")
	}
}
