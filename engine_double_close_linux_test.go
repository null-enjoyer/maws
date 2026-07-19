//go:build linux

package maws

import (
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// TestEngineDoubleCloseRejectedAtAppendPoint reproduces the close-after-close
// race at the wmu append point. The loop writing the first close is modeled by a
// direct ec.Write of a CLOSE frame: it must be accepted (the first close is never
// self-rejected) and land on the wire. A second CLOSE frame reaching the same
// append point - as the app's Conn.Close would after passing checkWritable while
// closeSent was still false - must be rejected with errCloseSent and append
// nothing, so two CLOSE frames never reach the wire (RFC 6455 5.5.1)
func TestEngineDoubleCloseRejectedAtAppendPoint(t *testing.T) {
	h := &openCaptureHandler{open: make(chan *Conn, 1)}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	conn := dialRawWS(t, srv.URL)

	var sc *Conn
	select {
	case sc = <-h.open:
	case <-time.After(5 * time.Second):
		t.Fatal("HandleOpen not called within 5s")
	}
	if sc == nil {
		t.Fatal("HandleOpen received a nil *Conn")
	}
	ec := engineConnOf(t, sc)

	closeFrame := frameBytes(true, frame.OpClose, false, formatClose(StatusNormalClosure, ""))

	// First close: models the loop's queueClose committing CLOSE#1. It must be
	// accepted whole, not self-rejected
	n, werr := ec.Write(closeFrame)
	if werr != nil {
		t.Fatalf("first close Write = (%d, %v), want (%d, nil)", n, werr, len(closeFrame))
	}
	if n != len(closeFrame) {
		t.Fatalf("first close Write reported %d bytes, want %d", n, len(closeFrame))
	}

	// CLOSE#1 must be on the wire
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	got := make([]byte, len(closeFrame))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read close frame: %v", err)
	}
	if op := frame.Opcode(got[0] & 0x0f); op != frame.OpClose {
		t.Fatalf("first frame opcode = %v, want close", op)
	}

	// Second close at the same append point (isClose no longer bypasses the gate)
	// must be rejected and append nothing
	n, werr = ec.Write(closeFrame)
	if werr != errCloseSent {
		t.Fatalf("second close Write = (%d, %v), want (0, %v)", n, werr, errCloseSent)
	}
	if n != 0 {
		t.Fatalf("second close Write reported %d bytes, want 0", n)
	}

	// No second CLOSE frame may follow the first on the wire
	assertNoFrameAfterClose(t, conn)
}
