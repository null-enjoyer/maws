//go:build linux

package maws

import (
	"bufio"
	"bytes"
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

type echoEngineHandler struct{}

func (echoEngineHandler) Handle(c *Conn, mt MessageType, data []byte) error {
	return c.WriteMessage(mt, data)
}

func dialRawWS(t *testing.T, rawURL string) net.Conn {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	key, err := httphead.GenerateKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	req := "GET / HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write handshake: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read handshake response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("handshake status = %d, want 101", resp.StatusCode)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestEngineCoalesceDoesNotMonopolizeShard(t *testing.T) {
	eng, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	aConn := dialRawWS(t, srv.URL)
	if _, err := aConn.Write(frameBytes(false, frame.OpBinary, true, []byte("x"))); err != nil {
		t.Fatalf("A open frame: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, 8192)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = aConn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			if _, rerr := aConn.Read(buf); rerr != nil {
				if ne, ok := rerr.(net.Error); ok && ne.Timeout() {
					continue
				}
				return
			}
		}
	}()

	ping := frameBytes(true, frame.OpPing, true, nil)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, werr := aConn.Write(ping); werr != nil {
				return
			}
		}
	}()

	time.Sleep(20 * time.Millisecond)

	bClient, _ := dialWS(t, srv.URL)
	payload := []byte("hello-from-B")
	if err := bClient.WriteMessage(Binary, payload); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("B WriteMessage: %v", err)
	}

	type readRes struct {
		data []byte
		err  error
	}
	done := make(chan readRes, 1)
	go func() {
		_, data, rerr := bClient.ReadMessage()
		done <- readRes{append([]byte(nil), data...), rerr}
	}()

	select {
	case r := <-done:
		close(stop)
		wg.Wait()
		if r.err != nil {
			t.Fatalf("B ReadMessage failed while A flooded pings: %v", r.err)
		}
		if !bytes.Equal(r.data, payload) {
			t.Fatalf("B echo = %q, want %q", r.data, payload)
		}
	case <-time.After(2 * time.Second):
		close(stop)
		wg.Wait()
		t.Fatal("victim B received no echo within 2s while attacker A dribbled a fragmented message + ping flood: " +
			"the shard loop is monopolized in onReadable (read-coalescing DoS regression)")
	}
}
