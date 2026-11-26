//go:build linux

package maws

import (
	"net/http/httptest"
	"testing"
	"time"
)

type shutdownGroupHandler struct {
	peers    []*Conn
	opened   chan struct{}
	overflow bool
	closing  bool
	closed   int
}

func (h *shutdownGroupHandler) HandleOpen(c *Conn) {
	h.peers = append(h.peers, c)
	h.opened <- struct{}{}
}

func (*shutdownGroupHandler) Handle(*Conn, MessageType, []byte) error { return nil }

func (h *shutdownGroupHandler) HandleClose(*Conn, error) {
	h.closed++
	if h.closing {
		return
	}
	h.closing = true
	for _, c := range h.peers {
		if h.overflow {
			_ = c.WriteMessage(Binary, make([]byte, 256))
		} else {
			_ = c.CloseNow()
		}
	}
	h.peers = nil
}

func TestEngineShutdownDoesNotRetainCallbackTasks(t *testing.T) {
	for _, action := range []string{"close-peers", "overflow-peers"} {
		for _, stop := range []string{"engine-close", "poller-error"} {
			t.Run(action+"/"+stop, func(t *testing.T) {
				h := &shutdownGroupHandler{opened: make(chan struct{}, 3), overflow: action == "overflow-peers"}
				e, err := NewEngine(h, EngineOptions{Workers: 1, WriteQueueLimit: 128})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				server := httptest.NewServer(e.Handler())
				t.Cleanup(server.Close)
				for range 3 {
					dialRawWS(t, server.URL)
					select {
					case <-h.opened:
					case <-time.After(5 * time.Second):
						t.Fatal("connection was not admitted")
					}
				}
				s := e.shards[0]
				if stop == "poller-error" {
					s.enqueue(func() { _ = s.poller.Close() })
					select {
					case <-s.done:
					case <-time.After(5 * time.Second):
						t.Fatal("failed poller did not stop")
					}
				}
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
				if h.closed != 3 || e.Count() != 0 {
					t.Fatalf("shutdown: close callbacks=%d live connections=%d", h.closed, e.Count())
				}
				s.taskMu.Lock()
				pending := len(s.tasks)
				s.taskMu.Unlock()
				if pending != 0 {
					t.Fatalf("stopped shard retained %d connection cleanup tasks", pending)
				}
			})
		}
	}
}
