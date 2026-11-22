//go:build linux

package maws

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// admitMode selects the Serve admission path a test exercises
type admitMode int

const (
	admitDirect  admitMode = iota // *net.TCPListener, accept4 and loop handshake
	admitWrapped                  // wrapper listener, ln.Accept and goroutine handshake
)

var admitModes = []admitMode{admitDirect, admitWrapped}

func (m admitMode) String() string {
	if m == admitDirect {
		return "direct"
	}
	return "wrapped"
}

// wrappedListener hides the *net.TCPListener type from Serve
type wrappedListener struct{ *net.TCPListener }

func forAdmitModes(t *testing.T, f func(t *testing.T, m admitMode)) {
	for _, m := range admitModes {
		t.Run(m.String(), func(t *testing.T) { f(t, m) })
	}
}

type admitTest struct {
	e       *Engine
	ln      *net.TCPListener
	addr    string
	done    <-chan error
	clients []net.Conn
	mode    admitMode
}

// newAdmitTest starts Serve with n clients already queued on the listener. In
// direct mode a first warm-up connection is accepted through ln.Accept, so the
// queued clients are accepted with accept4.
func newAdmitTest(t *testing.T, m admitMode, h Handler, up Upgrader, limit int64, timeout time.Duration, n int) *admitTest {
	t.Helper()
	if h == nil {
		h = echoEngineHandler{}
	}
	e, err := NewEngine(h, EngineOptions{Upgrader: up, Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	a := &admitTest{e: e, ln: ln, addr: ln.Addr().String(), mode: m}
	var warm net.Conn
	if m == admitDirect {
		warm = directTestDial(t, a.addr)
	}
	for i := 0; i < n; i++ {
		a.clients = append(a.clients, directTestDial(t, a.addr))
	}
	done := make(chan error, 1)
	a.done = done
	var l net.Listener = ln
	if m == admitWrapped {
		l = wrappedListener{ln}
	}
	go func() { done <- e.serveListener(l, limit, timeout) }()
	if m == admitDirect {
		deadline := time.Now().Add(2 * time.Second)
		for {
			listener, direct, _ := admitCounts(e)
			if listener >= 1 && direct >= uint64(n) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("queued clients not accepted directly: listener %d direct %d want %d", listener, direct, n)
			}
			time.Sleep(time.Millisecond)
		}
		_ = warm.Close()
	}
	return a
}

// client returns the next queued client
func (a *admitTest) client(t *testing.T) net.Conn {
	t.Helper()
	if len(a.clients) == 0 {
		t.Fatal("no queued client left")
	}
	c := a.clients[0]
	a.clients = a.clients[1:]
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func admitCounts(e *Engine) (listener, direct, empty uint64) {
	for _, s := range e.shards {
		listener += s.admit.listenerAccepts.Load()
		direct += s.admit.directAccepts.Load()
		empty += s.admit.emptyDrains.Load()
	}
	return listener, direct, empty
}

func directTestRequest(host, extra string) string {
	return "GET / HTTP/1.1\r\nHost: " + host + "\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" + extra + "\r\n"
}

func directTestDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func directTestReadFrame(t *testing.T, br *bufio.Reader) []byte {
	t.Helper()
	first, err := br.Peek(2)
	if err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, frame.HeaderSize(first[0], first[1]))
	if _, err := io.ReadFull(br, hdr); err != nil {
		t.Fatal(err)
	}
	h, _, err := frame.DecodeHeader(hdr)
	if err != nil {
		t.Fatal(err)
	}
	if h.Masked || h.Opcode != frame.OpBinary || h.Length > 4096 {
		t.Fatalf("unexpected frame: %+v", h)
	}
	p := make([]byte, int(h.Length))
	if _, err := io.ReadFull(br, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestEngineServePipelinedFrameAndDeadline(t *testing.T) {
	forAdmitModes(t, testEngineServePipelinedFrameAndDeadline)
}

func testEngineServePipelinedFrameAndDeadline(t *testing.T, m admitMode) {
	const limit = 512
	a := newAdmitTest(t, m, nil, Upgrader{Subprotocols: []string{"chat"}, Compression: true}, limit, 300*time.Millisecond, 1)
	addr := a.addr
	c := a.client(t)
	payload := bytes.Repeat([]byte("x"), 2048)
	fields := "Sec-WebSocket-Protocol: other, chat\r\nX-Pad: "
	padding := limit - len(directTestRequest(addr, fields+"\r\n"))
	req := directTestRequest(addr, fields+strings.Repeat("x", padding)+"\r\n")
	packet := append([]byte(req), frameBytes(true, frame.OpBinary, true, payload)...)
	if _, err := c.Write(packet); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 101 || resp.Header.Get("Sec-Websocket-Protocol") != "chat" || resp.Header.Get("Sec-Websocket-Extensions") != "" {
		t.Fatalf("unexpected handshake: %+v", resp)
	}
	if got := directTestReadFrame(t, br); !bytes.Equal(got, payload) {
		t.Fatalf("pipelined payload: %q", got)
	}
	time.Sleep(350 * time.Millisecond)
	if _, err := c.Write(frameBytes(true, frame.OpBinary, true, []byte("next"))); err != nil {
		t.Fatal(err)
	}
	if got := directTestReadFrame(t, br); string(got) != "next" {
		t.Fatalf("echo after deadline: %q", got)
	}
}

func TestEngineServeRejectsRequests(t *testing.T) {
	forAdmitModes(t, testEngineServeRejectsRequests)
}

func testEngineServeRejectsRequests(t *testing.T, m admitMode) {
	const limit = 1024
	a := newAdmitTest(t, m, nil, Upgrader{}, limit, 5*time.Second, 16)
	addr := a.addr
	valid := directTestRequest(addr, "")
	oversizePadding := limit + 1 - len(directTestRequest(addr, "X-Pad: \r\n"))
	for _, tc := range []struct {
		name, request string
		status        int
	}{
		{"method", strings.Replace(valid, "GET /", "POST /", 1), 405},
		{"origin", directTestRequest(addr, "Origin: http://foreign.invalid\r\n"), 403},
		{"version", strings.Replace(valid, "Version: 13", "Version: 12", 1), 400},
		{"key", strings.Replace(valid, "dGhlIHNhbXBsZSBub25jZQ==", "invalid", 1), 400},
		{"host", directTestRequest("bad host", ""), 400},
		{"missing-host", strings.Replace(valid, "Host: "+addr+"\r\n", "", 1), 400},
		{"duplicate-host", directTestRequest(addr, "Host: another\r\n"), 400},
		{"header-name", directTestRequest(addr, "Bad Name: value\r\n"), 400},
		{"header-value", directTestRequest(addr, "X-Test: val\x00ue\r\n"), 400},
		{"expect", directTestRequest(addr, "Expect: unsupported\r\n"), 417},
		{"continue", directTestRequest(addr, "Expect: 100-continue\r\n"), 417},
		{"body", directTestRequest(addr, "Content-Length: 4\r\n") + "body", 400},
		{"chunked", directTestRequest(addr, "Transfer-Encoding: chunked\r\n") + "0\r\n\r\n", 400},
		{"http10", strings.Replace(valid, "HTTP/1.1", "HTTP/1.0", 1), 400},
		{"absolute-form", strings.Replace(valid, "GET /", "GET http://example.org/", 1), 400},
		{"header-limit", directTestRequest(addr, "X-Pad: "+strings.Repeat("x", oversizePadding)+"\r\n"), 431},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := a.client(t)
			if _, err := io.WriteString(c, tc.request); err != nil {
				t.Fatal(err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: "GET"})
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status %d, want %d", resp.StatusCode, tc.status)
			}
			if tc.name == "version" && resp.Header.Get("Sec-WebSocket-Version") != "13" {
				t.Fatal("missing version advertisement")
			}
		})
	}
}

func TestEngineServeTimeoutAndClose(t *testing.T) {
	forAdmitModes(t, testEngineServeTimeoutAndClose)
}

func testEngineServeTimeoutAndClose(t *testing.T, m admitMode) {
	for _, closeEngine := range []bool{false, true} {
		t.Run(fmt.Sprint(closeEngine), func(t *testing.T) {
			a := newAdmitTest(t, m, nil, Upgrader{}, 1024, 40*time.Millisecond, 1)
			e, done := a.e, a.done
			c := a.client(t)
			if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: "); err != nil {
				t.Fatal(err)
			}
			if closeEngine {
				closed := make(chan struct{})
				go func() { _ = e.Close(); close(closed) }()
				select {
				case <-closed:
				case <-time.After(time.Second):
					t.Fatal("Close blocked on partial handshake")
				}
			}
			_, err := io.ReadAll(c)
			if nerr, ok := err.(net.Error); ok && nerr.Timeout() {
				t.Fatal("partial handshake remained open")
			}
			_ = e.Close()
			select {
			case err := <-done:
				if !errors.Is(err, net.ErrClosed) {
					t.Fatalf("Serve returned %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("Serve did not return")
			}
			if e.Count() != 0 {
				t.Fatalf("live connections: %d", e.Count())
			}
		})
	}
}

func TestEngineServeCloseOwnsUpgradedConnections(t *testing.T) {
	forAdmitModes(t, testEngineServeCloseOwnsUpgradedConnections)
}

func testEngineServeCloseOwnsUpgradedConnections(t *testing.T, m admitMode) {
	a := newAdmitTest(t, m, nil, Upgrader{}, 1024, time.Second, 1)
	e, addr, done := a.e, a.addr, a.done
	c := a.client(t)
	if _, err := io.WriteString(c, directTestRequest(addr, "")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil || resp.StatusCode != 101 {
		t.Fatalf("handshake: %v %v", resp, err)
	}
	if _, err = c.Write(frameBytes(true, frame.OpBinary, true, []byte("ping"))); err != nil {
		t.Fatal(err)
	}
	if string(directTestReadFrame(t, br)) != "ping" {
		t.Fatal("bad echo")
	}
	_ = e.Close()
	if _, err = br.ReadByte(); err == nil {
		t.Fatal("upgraded connection remained open")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal("upgraded connection did not close before deadline")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Serve did not return")
	}
	if e.Count() != 0 {
		t.Fatalf("live connections: %d", e.Count())
	}
}

func TestEngineServeRejectsTLSListener(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Serve(tls.NewListener(ln, &tls.Config{MinVersion: tls.VersionTLS12})) }()
	c := directTestDial(t, ln.Addr().String())
	if _, err = c.Read(make([]byte, 1)); err == nil {
		t.Fatal("TLS transport accepted")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatal("TLS transport was not rejected before deadline")
	}
	select {
	case err := <-done:
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("Serve returned %v, want unsupported transport", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve did not return")
	}
	if err = ln.SetDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("listener after Serve: %v", err)
	}
}

func TestEngineServeAcceptError(t *testing.T) {
	forAdmitModes(t, testEngineServeAcceptError)
}

func testEngineServeAcceptError(t *testing.T, m admitMode) {
	a := newAdmitTest(t, m, nil, Upgrader{}, engineHeaderLimit, engineHandshakeTimeout, 2)
	ln, done := a.ln, a.done
	pending := a.client(t)
	conn := a.client(t)
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	br := upgradeTestClient(t, conn, a.addr)
	echo := func(msg string) {
		t.Helper()
		if _, err := conn.Write(frameBytes(true, frame.OpBinary, true, []byte(msg))); err != nil {
			t.Fatal(err)
		}
		if got := string(directTestReadFrame(t, br)); got != msg {
			t.Fatalf("echo = %q, want %q", got, msg)
		}
	}
	echo("before")
	if err := ln.SetDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Serve returned %v, want Accept timeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve blocked on pending handshake after Accept failed")
	}
	if _, err := ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("listener after Serve: %v", err)
	}
	if _, err := pending.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("pending connection after Serve: %v", err)
	}
	echo("after")
}

// upgradeTestClient performs the opening handshake on c
func upgradeTestClient(t *testing.T, c net.Conn, addr string) *bufio.Reader {
	t.Helper()
	if _, err := io.WriteString(c, directTestRequest(addr, "")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("handshake: %v %v", resp, err)
	}
	return br
}

func TestEngineServeAfterClose(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	_ = e.Close()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Serve(ln); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Serve: %v", err)
	}
	if _, err = ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("listener not closed: %v", err)
	}
}

func TestEngineServeNegotiatesCompression(t *testing.T) {
	forAdmitModes(t, testEngineServeNegotiatesCompression)
}

func testEngineServeNegotiatesCompression(t *testing.T, m admitMode) {
	a := newAdmitTest(t, m, nil, Upgrader{Compression: true}, 1024, time.Second, 1)
	addr := a.addr
	c := a.client(t)
	if _, err := io.WriteString(c, directTestRequest(addr, "Sec-WebSocket-Extensions: permessage-deflate\r\n")); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: "GET"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 101 || !strings.Contains(resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate") {
		t.Fatalf("compression handshake: %+v", resp)
	}
}

func TestEngineServeCloseRace(t *testing.T) {
	forAdmitModes(t, testEngineServeCloseRace)
}

func testEngineServeCloseRace(t *testing.T, m admitMode) {
	for i := 0; i < 12; i++ {
		a := newAdmitTest(t, m, nil, Upgrader{}, 1024, time.Second, 4)
		e, addr, done := a.e, a.addr, a.done
		ready := make(chan error, 4)
		release := make(chan struct{})
		clients := make(chan struct{}, 4)
		for j := 0; j < 4; j++ {
			c := a.client(t)
			go func() {
				defer func() { clients <- struct{}{} }()
				request := directTestRequest(addr, "")
				_, err := io.WriteString(c, request[:len(request)-2])
				ready <- err
				<-release
				_, _ = io.WriteString(c, request[len(request)-2:])
				_, _ = http.ReadResponse(bufio.NewReader(c), &http.Request{Method: "GET"})
				_ = c.Close()
			}()
		}
		for j := 0; j < 4; j++ {
			if err := <-ready; err != nil {
				close(release)
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(time.Second)
		for directTestPending(e) != 4 {
			if time.Now().After(deadline) {
				close(release)
				t.Fatal("clients were not admitted")
			}
			time.Sleep(time.Millisecond)
		}
		close(release)
		_ = e.Close()
		for j := 0; j < 4; j++ {
			select {
			case <-clients:
			case <-time.After(2 * time.Second):
				t.Fatal("client blocked during Close")
			}
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Serve blocked during Close")
		}
		if e.Count() != 0 {
			t.Fatalf("live connections after Close: %d", e.Count())
		}
	}
}

func directTestPending(e *Engine) int {
	e.listenerMu.Lock()
	defer e.listenerMu.Unlock()
	total := 0
	for s := range e.listeners {
		s.mu.Lock()
		total += len(s.pending)
		s.mu.Unlock()
		total += int(s.loopPending.Load())
	}
	return total
}
