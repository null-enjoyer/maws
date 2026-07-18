//go:build linux

package maws

import (
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// openCaptureHandler hands the server-side *Conn to the test via HandleOpen so it
// can hold that Conn's write mutex, standing in for an off-loop application writer
type openCaptureHandler struct {
	open chan *Conn
}

func (h *openCaptureHandler) Handle(c *Conn, mt MessageType, data []byte) error { return nil }
func (h *openCaptureHandler) HandleOpen(c *Conn)                                { h.open <- c }

// TestEngineAutoPongBypassesHeldConnMutex holds a connection's c.mu (as a slow
// off-loop writer would) and then pings it. The shard loop must still answer the
// ping instead of blocking on the held mutex, proving the auto-pong takes the
// wmu-serialized bypass rather than stalling the whole shard behind one writer
func TestEngineAutoPongBypassesHeldConnMutex(t *testing.T) {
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

	// Hold c.mu before the ping is even on the wire, so when the loop dispatches
	// the auto-pong the mutex is guaranteed contended and TryLock must fail
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if _, err := conn.Write(frameBytes(true, frame.OpPing, true, []byte("hi"))); err != nil {
		t.Fatalf("write ping: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	pong := make([]byte, 4) // unmasked pong: 2-byte header + 2-byte payload
	if _, err := io.ReadFull(conn, pong); err != nil {
		t.Fatalf("read pong while c.mu held: %v (auto-pong blocked on the held mutex?)", err)
	}
	if op := frame.Opcode(pong[0] & 0x0f); op != frame.OpPong {
		t.Fatalf("reply opcode = %v, want pong", op)
	}
	if pong[0]&0x80 == 0 {
		t.Fatalf("pong FIN not set: header byte %#x", pong[0])
	}
	if pong[1] != 0x02 || string(pong[2:]) != "hi" {
		t.Fatalf("pong payload = %q (len byte %#x), want \"hi\"", pong[2:], pong[1])
	}
}
