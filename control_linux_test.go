//go:build linux

package maws

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"testing"
	"time"
)

type controlEngineHandler struct {
	open  chan *Conn
	pongs chan string
	close chan error
}

func (h *controlEngineHandler) Handle(*Conn, MessageType, []byte) error { return nil }
func (h *controlEngineHandler) HandleOpen(c *Conn)                      { h.open <- c }
func (h *controlEngineHandler) HandlePing(c *Conn, data []byte) error   { return c.Pong(data) }
func (h *controlEngineHandler) HandlePong(_ *Conn, data []byte) error {
	h.pongs <- string(data)
	return nil
}
func (h *controlEngineHandler) HandleClose(_ *Conn, err error) { h.close <- err }

func TestEngineControlHandlersAndPingContext(t *testing.T) {
	h := &controlEngineHandler{open: make(chan *Conn, 1), pongs: make(chan string, 4), close: make(chan error, 1)}
	engine, err := NewEngine(h, EngineOptions{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	srv := httptest.NewServer(engine.Handler())
	t.Cleanup(srv.Close)
	peer := dialRawWS(t, srv.URL)
	t.Cleanup(func() { _ = peer.Close() })
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	c := <-h.open
	sendControlFrame(t, peer, 9, []byte("echo"))
	op, data := readControlFrame(t, peer)
	if op != 10 || string(data) != "echo" {
		t.Fatal("Engine pong mismatch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.PingContext(ctx) }()
	_, payload := readControlFrame(t, peer)
	sendControlFrame(t, peer, 10, []byte("unrelated"))
	<-h.pongs
	select {
	case err := <-result:
		t.Fatalf("unexpected pong completed ping: %v", err)
	default:
	}
	sendControlFrame(t, peer, 10, payload)
	if err := waitPing(t, result); err != nil {
		t.Fatal(err)
	}
	if got := <-h.pongs; got != string(payload) {
		t.Fatal("missing Engine pong callback")
	}

	c.SetPingHandler(func(data []byte) error { return c.Pong(append([]byte("custom:"), data...)) })
	sendControlFrame(t, peer, 9, []byte("echo"))
	op, data = readControlFrame(t, peer)
	if op != 10 || string(data) != "custom:echo" {
		t.Fatal("Conn ping handler did not override Engine handler")
	}

	go func() { result <- c.PingContext(context.Background()) }()
	readControlFrame(t, peer)
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	if err := waitPing(t, result); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestEngineControlHandlerError(t *testing.T) {
	h := &openCaptureHandler{open: make(chan *Conn, 1)}
	engine, err := NewEngine(h, EngineOptions{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	srv := httptest.NewServer(engine.Handler())
	t.Cleanup(srv.Close)
	peer := dialRawWS(t, srv.URL)
	t.Cleanup(func() { _ = peer.Close() })
	_ = peer.SetDeadline(time.Now().Add(3 * time.Second))
	c := <-h.open
	c.SetPongHandler(func([]byte) error { return errors.New("stop") })
	result := make(chan error, 1)
	go func() { result <- c.PingContext(context.Background()) }()
	_, payload := readControlFrame(t, peer)
	sendControlFrame(t, peer, 10, payload)
	if err := waitPing(t, result); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := peer.Read(b[:]); err == nil {
		t.Fatal("connection survived handler error")
	}
}
