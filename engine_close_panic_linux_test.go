//go:build linux

package maws

import (
	"net/http/httptest"
	"testing"
	"time"
)

// panicCloseHandler records that HandleClose ran, then panics from inside it. It
// implements only Handler and CloseHandler so the panic exercises teardown's
// close-handler containment
type panicCloseHandler struct {
	closed chan struct{}
}

func (h *panicCloseHandler) Handle(c *Conn, mt MessageType, data []byte) error { return nil }

func (h *panicCloseHandler) HandleClose(c *Conn, err error) {
	select {
	case h.closed <- struct{}{}:
	default:
	}
	panic("close handler boom")
}

// TestEngineCloseHandlerPanicContained: a HandleClose that panics during
// shutdown teardown must not escape the shard loop goroutine and kill the
// process. Without containment the panic on shutdownConns aborts the binary
func TestEngineCloseHandlerPanicContained(t *testing.T) {
	h := &panicCloseHandler{closed: make(chan struct{}, 1)}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	dialRawWS(t, srv.URL)
	waitEngineCount(t, eng, 1)

	// Close drives shutdownConns -> teardown -> HandleClose (which panics) on the
	// shard loop goroutine, a path with no outer recover. If the panic is
	// contained, Close returns normally
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case <-h.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("HandleClose not called within 5s")
	}

	if n := eng.Count(); n != 0 {
		t.Fatalf("Count() = %d after Close, want 0", n)
	}
}
