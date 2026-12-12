//go:build linux

package maws

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// panicCloseHandler records that HandleClose ran then panics from inside it, so the
// panic exercises teardown's close-handler containment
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

// TestEngineCloseHandlerPanicContained: a HandleClose that panics during shutdown
// teardown must not escape the shard loop goroutine and kill the process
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

type panicOnceHandler struct {
	onOpen bool
	failed bool
	closed chan error
}

func (h *panicOnceHandler) HandleOpen(*Conn) {
	if h.onOpen && !h.failed {
		h.failed = true
		panic("open")
	}
}
func (h *panicOnceHandler) Handle(c *Conn, typ MessageType, data []byte) error {
	if !h.failed {
		h.failed = true
		panic("message")
	}
	return c.WriteMessage(typ, data)
}
func (h *panicOnceHandler) HandleClose(_ *Conn, err error) { h.closed <- err }

func TestEngineShardSurvivesHandlerPanic(t *testing.T) {
	for _, stage := range []string{"open", "message"} {
		t.Run(stage, func(t *testing.T) {
			h := &panicOnceHandler{onOpen: stage == "open", closed: make(chan error, 2)}
			e, err := NewEngine(h, EngineOptions{Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			srv := httptest.NewServer(e.Handler())
			defer srv.Close()
			dial := func() *Conn {
				t.Helper()
				d := Dialer{HandshakeTimeout: 5 * time.Second}
				c, _, err := d.Dial(t.Context(), httpToWS(srv.URL))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.CloseNow() })
				if err := c.NetConn().SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
					t.Fatal(err)
				}
				return c
			}
			first := dial()
			if stage == "message" {
				if err := first.WriteMessage(Text, []byte("first")); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-h.closed:
				if err == nil || !strings.Contains(err.Error(), stage) {
					t.Fatalf("close cause: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("missing close callback")
			}
			second := dial()
			if err := second.WriteMessage(Text, []byte("second")); err != nil {
				t.Fatal(err)
			}
			typ, got, err := second.ReadMessage()
			if err != nil || typ != Text || string(got) != "second" {
				t.Fatalf("echo after panic: %v %q %v", typ, got, err)
			}
		})
	}
}
