//go:build linux

package maws

import (
	"bytes"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// echoCloseRecorder echoes each message and remembers the teardown cause so a
// test can prove the connection was not torn down as a slow consumer.
type echoCloseRecorder struct {
	mu       sync.Mutex
	closeErr error
	closed   bool
}

func (h *echoCloseRecorder) Handle(c *Conn, mt MessageType, data []byte) error {
	return c.WriteMessage(mt, data)
}

func (h *echoCloseRecorder) HandleClose(_ *Conn, err error) {
	h.mu.Lock()
	h.closeErr = err
	h.closed = true
	h.mu.Unlock()
}

// TestEngineDefaultWriteQueueFitsMaxSizeFrame guards the derived WriteQueueLimit
// floor. NewEngine sizes the floor from the max message PAYLOAD, but both write
// gates reject on the whole FRAME (header + payload). When maxMessageSize
// exceeds the 4 MiB floor and WriteQueueLimit is left unset, the derived cap
// must leave room for the frame header, or echoing a legal max-size message
// tears the healthy connection down as a slow consumer before the echo ever
// reaches the wire. Against the payload-only floor this test fails; with the
// header-adjusted floor it passes.
func TestEngineDefaultWriteQueueFitsMaxSizeFrame(t *testing.T) {
	const maxMsg = 5 << 20 // above the 4 MiB floor so wq is derived from it
	h := &echoCloseRecorder{}
	eng, err := NewEngine(h, EngineOptions{
		Upgrader:   Upgrader{MaxMessageSize: maxMsg},
		Workers:    1,
		SpinBudget: -1,
		// WriteQueueLimit left unset: the derived floor is what we exercise
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	client, _ := dialWS(t, srv.URL)

	// Exactly the max size: the parser accepts it (strict > on the read limit)
	// and the echo becomes the largest legal frame (header + maxMsg payload).
	payload := make([]byte, maxMsg)
	for i := range payload {
		payload[i] = byte(i)
	}
	if err := client.WriteMessage(Binary, payload); err != nil {
		t.Fatalf("client WriteMessage: %v", err)
	}

	type res struct {
		data []byte
		err  error
	}
	done := make(chan res, 1)
	go func() {
		_, data, rerr := client.ReadMessage()
		done <- res{append([]byte(nil), data...), rerr}
	}()

	select {
	case r := <-done:
		if r.err != nil {
			h.mu.Lock()
			cause := h.closeErr
			h.mu.Unlock()
			if errors.Is(cause, errEngineSlowConsumer) {
				t.Fatalf("healthy connection torn down as slow consumer on a legal max-size echo: "+
					"derived WriteQueueLimit covers the payload but not the frame header (read err: %v)", r.err)
			}
			t.Fatalf("client ReadMessage: %v", r.err)
		}
		if !bytes.Equal(r.data, payload) {
			t.Fatalf("echo mismatch: got %d bytes, want %d", len(r.data), len(payload))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no echo within 5s: the max-size message was dropped, most likely a slow-consumer teardown on the derived WriteQueueLimit")
	}

	// A slow-consumer teardown fires HandleClose; on the healthy path it must not.
	h.mu.Lock()
	closed, cause := h.closed, h.closeErr
	h.mu.Unlock()
	if closed && errors.Is(cause, errEngineSlowConsumer) {
		t.Fatalf("connection torn down as slow consumer despite a legal max-size frame: %v", cause)
	}
}
