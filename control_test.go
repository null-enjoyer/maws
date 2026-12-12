package maws

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func controlPipe(t *testing.T) (*Conn, net.Conn) {
	t.Helper()
	transport, peer := net.Pipe()
	c := newConn(transport, bufio.NewReader(transport), true, connOpts{})
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { _ = c.CloseNow(); _ = peer.Close() })
	return c, peer
}

func readControlFrame(t *testing.T, r io.Reader) (byte, []byte) {
	t.Helper()
	var header [2]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		t.Fatal(err)
	}
	if header[1]&0x7f > 125 {
		t.Fatal("expected short frame")
	}
	payload := make([]byte, int(header[1]&0x7f))
	var mask [4]byte
	if header[1]&0x80 != 0 {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatal(err)
	}
	if header[1]&0x80 != 0 {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return header[0] & 0xf, payload
}

func sendControlFrame(t *testing.T, peer net.Conn, opcode byte, data []byte) {
	t.Helper()
	if _, err := peer.Write((df{fin: true, opcode: opcode, masked: true, payload: data}).bytes()); err != nil {
		t.Error(err)
	}
}

func drainControl(t *testing.T, c *Conn) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				done <- err
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = c.CloseNow()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("reader did not exit")
		}
	})
	return done
}

func waitPing(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(time.Second):
		t.Fatal("ping did not finish")
		return nil
	}
}

func TestPingContextMatchesPong(t *testing.T) {
	c, peer := controlPipe(t)
	observed := make(chan string, 4)
	c.SetPongHandler(func(data []byte) error { observed <- string(data); return nil })
	drainControl(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.PingContext(ctx) }()
	op, payload := readControlFrame(t, peer)
	if op != 9 {
		t.Fatalf("opcode %d", op)
	}
	sendControlFrame(t, peer, 10, []byte("unrelated"))
	<-observed
	select {
	case err := <-result:
		t.Fatalf("unrelated pong completed ping: %v", err)
	default:
	}
	sendControlFrame(t, peer, 10, payload)
	if err := waitPing(t, result); err != nil {
		t.Fatal(err)
	}
	if got := <-observed; got != string(payload) {
		t.Fatal("callback lost matching pong")
	}
	sendControlFrame(t, peer, 10, payload)
	<-observed
}

func TestPingContextConcurrentReplies(t *testing.T) {
	c, peer := controlPipe(t)
	drainControl(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	const count = 8
	result := make(chan error, count)
	for range count {
		go func() { result <- c.PingContext(ctx) }()
	}
	payloads := make([][]byte, count)
	seen := make(map[string]bool)
	for i := range payloads {
		op, payload := readControlFrame(t, peer)
		if op != 9 || seen[string(payload)] {
			t.Fatal("ping payloads are not unique")
		}
		seen[string(payload)] = true
		payloads[i] = payload
	}
	for i := count - 1; i >= 0; i-- {
		sendControlFrame(t, peer, 10, payloads[i])
		if err := waitPing(t, result); err != nil {
			t.Fatal(err)
		}
	}
	s := c.control.Load()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) != 0 {
		t.Fatal("pending pings retained")
	}
}

func TestPingContextCancelAndRetry(t *testing.T) {
	c, peer := controlPipe(t)
	observed := make(chan struct{}, 1)
	c.SetPongHandler(func([]byte) error { observed <- struct{}{}; return nil })
	drainControl(t, c)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- c.PingContext(ctx) }()
	_, old := readControlFrame(t, peer)
	// Synchronize with the completed write before canceling the pong wait
	c.mu.Lock()
	writeErr := c.writeErr
	c.mu.Unlock()
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	cancel()
	if err := waitPing(t, result); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	go func() { result <- c.PingContext(ctx2) }()
	_, next := readControlFrame(t, peer)
	sendControlFrame(t, peer, 10, old)
	<-observed
	select {
	case err := <-result:
		t.Fatalf("stale reply completed ping: %v", err)
	default:
	}
	sendControlFrame(t, peer, 10, next)
	<-observed
	if err := waitPing(t, result); err != nil {
		t.Fatal(err)
	}
}

func TestPingContextClose(t *testing.T) {
	for _, closePeer := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "peer"}[closePeer], func(t *testing.T) {
			c, peer := controlPipe(t)
			drainControl(t, c)
			result := make(chan error, 1)
			go func() { result <- c.PingContext(context.Background()) }()
			readControlFrame(t, peer)
			if closePeer {
				_ = peer.Close()
			} else {
				_ = c.CloseNow()
			}
			if err := waitPing(t, result); !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
			if err := c.PingContext(context.Background()); !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}

func TestPingContextCancellationDuringWrite(t *testing.T) {
	for _, locked := range []bool{false, true} {
		t.Run(map[bool]string{false: "transport", true: "mutex"}[locked], func(t *testing.T) {
			c, _ := controlPipe(t)
			if locked {
				c.mu.Lock()
				defer c.mu.Unlock()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- c.PingContext(ctx) }()
			if err := waitPing(t, result); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			if c.transportClosed.Load() == locked {
				t.Fatal("unexpected transport close state")
			}
		})
	}
}

func TestControlHandlers(t *testing.T) {
	c, peer := controlPipe(t)
	ping := make(chan []byte, 1)
	c.SetPingHandler(func(data []byte) error { ping <- bytes.Clone(data); return c.Pong(data) })
	drainControl(t, c)
	sent := make(chan struct{})
	go func() { sendControlFrame(t, peer, 9, []byte("hello")); close(sent) }()
	op, data := readControlFrame(t, peer)
	<-sent
	if op != 10 || string(data) != "hello" || string(<-ping) != "hello" {
		t.Fatal("custom pong mismatch")
	}
	c.SetPingHandler(nil)
	go func() { sendControlFrame(t, peer, 9, []byte("default")) }()
	op, data = readControlFrame(t, peer)
	if op != 10 || string(data) != "default" {
		t.Fatal("default pong mismatch")
	}
	if err := c.Pong(make([]byte, 126)); !errors.Is(err, ErrControlTooLong) {
		t.Fatal(err)
	}
}

func TestControlHandlerError(t *testing.T) {
	for _, op := range []byte{9, 10} {
		t.Run(map[byte]string{9: "ping", 10: "pong"}[op], func(t *testing.T) {
			c, peer := controlPipe(t)
			want := errors.New("handler failed")
			handler := func([]byte) error { return want }
			if op == 9 {
				c.SetPingHandler(handler)
			} else {
				c.SetPongHandler(handler)
			}
			go sendControlFrame(t, peer, op, nil)
			if _, _, err := c.ReadMessage(); !errors.Is(err, want) {
				t.Fatal(err)
			}
			if _, _, err := c.ReadMessage(); !errors.Is(err, want) {
				t.Fatal("read error is not sticky")
			}
			if err := c.PingContext(context.Background()); !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}

func TestPingContextPeerCloseFrame(t *testing.T) {
	c, peer := controlPipe(t)
	drainControl(t, c)
	result := make(chan error, 1)
	go func() { result <- c.PingContext(context.Background()) }()
	readControlFrame(t, peer)
	go sendControlFrame(t, peer, 8, []byte{3, 232})
	op, _ := readControlFrame(t, peer)
	if op != 8 {
		t.Fatal("missing close reply")
	}
	if err := waitPing(t, result); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestPingContextRacesClose(t *testing.T) {
	for range 32 {
		c, peer := controlPipe(t)
		result := make(chan error, 1)
		go func() { result <- c.PingContext(context.Background()) }()
		_ = c.CloseNow()
		_ = peer.Close()
		if err := waitPing(t, result); !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		s := c.control.Load()
		s.mu.Lock()
		pending := len(s.pending)
		s.mu.Unlock()
		if pending != 0 {
			t.Fatal("closed connection retained pending ping")
		}
	}
}

func TestClosedConnectionRejectsControlWork(t *testing.T) {
	c, peer := controlPipe(t)
	if err := c.CloseNow(); err != nil {
		t.Fatal(err)
	}
	c.SetPingHandler(func([]byte) error { t.Error("ping after close"); return nil })
	c.SetPongHandler(func([]byte) error { t.Error("pong after close"); return nil })
	if err := c.PingContext(t.Context()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ping after close: %v", err)
	}
	var b [1]byte
	if n, err := peer.Read(b[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected control traffic: %d %v", n, err)
	}
}

func TestPingAlreadyCanceled(t *testing.T) {
	c, _ := controlPipe(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.PingContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ping: %v", err)
	}
	if err := c.SetWriteDeadline(time.Now()); err != nil {
		t.Fatalf("cancellation closed transport: %v", err)
	}
}

func TestPeerCloseErrorIncludesStatusAndReason(t *testing.T) {
	c, peer := controlPipe(t)
	go func() {
		_, _ = peer.Write(frameBytes(true, 8, true, formatClose(StatusGoingAway, "maintenance")))
		_, _ = io.Copy(io.Discard, peer)
	}()
	_ = c.NetConn().SetDeadline(time.Now().Add(5 * time.Second))
	_, _, err := c.ReadMessage()
	if CloseStatus(err) != StatusGoingAway || !strings.Contains(err.Error(), "1001") || !strings.Contains(err.Error(), "maintenance") {
		t.Fatalf("peer close: %v", err)
	}
}
