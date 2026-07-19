//go:build linux

package maws

import (
	"io"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// TestEngineCloseBypassesHeldConnMutex holds a conn's c.mu (a slow off-loop writer)
// then feeds a protocol violation. handleParseErr must still emit the close frame
// without blocking the shard loop on the held mutex
func TestEngineCloseBypassesHeldConnMutex(t *testing.T) {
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

	// Hold c.mu so the loop's close path must fail TryLock and take the bypass
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// An unmasked frame from a client is a protocol error, driving handleParseErr
	if _, err := conn.Write(frameBytes(true, frame.OpBinary, false, []byte("x"))); err != nil {
		t.Fatalf("write unmasked frame: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		t.Fatalf("read close header while c.mu held: %v (close blocked on the held mutex?)", err)
	}
	if op := frame.Opcode(hdr[0] & 0x0f); op != frame.OpClose {
		t.Fatalf("reply opcode = %v, want close", op)
	}
	if hdr[0]&0x80 == 0 {
		t.Fatalf("close FIN not set: header byte %#x", hdr[0])
	}
	// Drain the close payload (status code) so the frame is fully consumed
	if n := int(hdr[1] & 0x7f); n > 0 {
		if _, err := io.ReadFull(conn, make([]byte, n)); err != nil {
			t.Fatalf("read close payload: %v", err)
		}
	}
}

// TestEngineQueuedPongSuppressedAfterClose: a close frame has been sent and c.mu is
// held, then a ping arrives. The auto-pong takes the bypass, which must observe
// closeSent and drop the pong, not queue it behind the close already on the wire
func TestEngineQueuedPongSuppressedAfterClose(t *testing.T) {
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

	// Send the close frame first (off-loop, as an app writer would), which sets
	// closeSent under c.mu
	if err := sc.Close(StatusNormalClosure, ""); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Read the close frame off the wire: 2-byte header + 2-byte status payload
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	closeFrame := make([]byte, 4)
	if _, err := io.ReadFull(conn, closeFrame); err != nil {
		t.Fatalf("read close frame: %v", err)
	}
	if op := frame.Opcode(closeFrame[0] & 0x0f); op != frame.OpClose {
		t.Fatalf("first frame opcode = %v, want close", op)
	}

	// Hold c.mu as a lingering off-loop Close would, forcing the ping's auto-pong
	// down the bypass path
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if _, err := conn.Write(frameBytes(true, frame.OpPing, true, []byte("hi"))); err != nil {
		t.Fatalf("write ping: %v", err)
	}

	// No pong may follow the close. A read timeout or EOF is the pass signal, any
	// further byte means a pong was queued behind the close
	_ = conn.SetReadDeadline(time.Now().Add(750 * time.Millisecond))
	extra := make([]byte, 1)
	n, rerr := conn.Read(extra)
	if n > 0 {
		t.Fatalf("unexpected byte after close (%#x) - pong queued behind close?", extra[0])
	}
	if rerr == nil {
		t.Fatal("expected read timeout or EOF after close, got nil error")
	}
	if ne, ok := rerr.(net.Error); ok && ne.Timeout() {
		return // no pong emitted - correct
	}
	if rerr == io.EOF {
		return // connection ended without a pong - also correct
	}
	t.Fatalf("unexpected read error after close: %v", rerr)
}
