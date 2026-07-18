//go:build linux

package maws

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
)

// slowConsumerHandler echoes an oversized payload that cannot fit under the
// engine's WriteQueueLimit, then swallows the write error so the teardown must
// come from the queue-overflow path rather than a returned handler error
type slowConsumerHandler struct {
	payload []byte
	closed  chan error
}

func (h *slowConsumerHandler) Handle(c *Conn, mt MessageType, data []byte) error {
	_ = c.WriteMessage(Binary, h.payload)
	return nil
}

func (h *slowConsumerHandler) HandleClose(c *Conn, err error) {
	select {
	case h.closed <- err:
	default:
	}
}

// TestEngineSlowConsumerTeardown: a write that overflows WriteQueueLimit must
// tear the connection down (HandleClose fires with errEngineSlowConsumer and
// Count returns to 0), not leave a registered, sticky-poisoned zombie
func TestEngineSlowConsumerTeardown(t *testing.T) {
	h := &slowConsumerHandler{
		payload: make([]byte, 8192),
		closed:  make(chan error, 1),
	}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1, WriteQueueLimit: 128})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	conn := dialRawWS(t, srv.URL)
	// A single small message triggers Handle, which tries to echo 8 KiB into a
	// 128-byte queue
	if _, err := conn.Write(frameBytes(true, frame.OpBinary, true, []byte("go"))); err != nil {
		t.Fatalf("write trigger: %v", err)
	}

	select {
	case cause := <-h.closed:
		if !errors.Is(cause, errEngineSlowConsumer) {
			t.Fatalf("HandleClose cause = %v, want errEngineSlowConsumer", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("slow consumer not torn down within 5s")
	}

	deadline := time.Now().Add(5 * time.Second)
	for eng.Count() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("Count() = %d after teardown, want 0", eng.Count())
		}
		time.Sleep(time.Millisecond)
	}
}

// dialRawWSHandshake performs a best-effort raw WebSocket handshake without any
// t.Fatal, so it is safe to call from a goroutine racing engine shutdown. It
// returns the connection (which the caller must close) or nil on any failure
func dialRawWSHandshake(host string) net.Conn {
	conn, err := net.Dial("tcp", host)
	if err != nil {
		return nil
	}
	key, err := httphead.GenerateKey()
	if err != nil {
		_ = conn.Close()
		return nil
	}
	req := "GET / HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		_ = conn.Close()
		return nil
	}
	br := bufio.NewReader(conn)
	if _, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet}); err != nil {
		_ = conn.Close()
		return nil
	}
	return conn
}

// TestEngineRegisterCloseRace hammers concurrent registration against Engine
// Close so a handshake that finishes just as a shard is stopping exercises the
// regMu-ordered recheck + enqueue and the loop's final task drain. Under -race
// it asserts the register/Close/loop interaction is free of data races and that
// Close never hangs or leaves a lingering count
func TestEngineRegisterCloseRace(t *testing.T) {
	for iter := 0; iter < 25; iter++ {
		eng, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 2, SpinBudget: -1})
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		srv := httptest.NewServer(eng.Handler())
		host := mustHost(t, srv.URL)

		var wg sync.WaitGroup
		conns := make([]net.Conn, 12)
		var cmu sync.Mutex
		for i := 0; i < len(conns); i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if c := dialRawWSHandshake(host); c != nil {
					cmu.Lock()
					conns[i] = c
					cmu.Unlock()
				}
			}(i)
		}

		// Close concurrently with the in-flight registrations
		go func() { _ = eng.Close() }()

		wg.Wait()
		_ = eng.Close()
		for _, c := range conns {
			if c != nil {
				_ = c.Close()
			}
		}
		srv.Close()

		if n := eng.Count(); n != 0 {
			t.Fatalf("iter %d: Count() = %d after Close, want 0", iter, n)
		}
	}
}

func mustHost(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	return u.Host
}
