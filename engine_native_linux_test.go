//go:build linux

package maws

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

func nativeTestPair(t *testing.T) (*nativeHandshakeConn, int) {
	t.Helper()
	pair, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := &nativeHandshakeConn{fd: pair[0]}
	t.Cleanup(func() { _ = c.Close(); _ = syscall.Close(pair[1]) })
	return c, pair[1]
}

func nativeTestWaitPollable(t *testing.T, c *nativeHandshakeConn) {
	t.Helper()
	until := time.Now().Add(time.Second)
	for {
		c.mu.Lock()
		pollable := c.file != nil
		c.mu.Unlock()
		if pollable {
			return
		}
		if time.Now().After(until) {
			t.Fatal("read never reached the netpoll fallback")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestNativeHandshakeFDTransfer(t *testing.T) {
	for _, slow := range []bool{false, true} {
		t.Run(strconv.FormatBool(slow), func(t *testing.T) {
			c, peer := nativeTestPair(t)
			original := c.fd
			if err := c.SetDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			read := make(chan error, 1)
			payload := []byte("handshake")
			receive := func() {
				p := make([]byte, len(payload))
				_, err := io.ReadFull(c, p)
				if err == nil && !bytes.Equal(p, payload) {
					err = errors.New("wrong handshake bytes")
				}
				read <- err
			}
			if slow {
				go receive()
				nativeTestWaitPollable(t, c)
			}
			if _, err := syscall.Write(peer, payload); err != nil {
				t.Fatal(err)
			}
			if !slow {
				receive()
			}
			if err := <-read; err != nil {
				t.Fatal(err)
			}

			fd, err := c.releaseFD()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = syscall.Close(fd) })
			if same := fd == original; same == slow {
				t.Fatalf("fd=%d original=%d slow=%v", fd, original, slow)
			}
			flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFD, 0)
			if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
				t.Fatalf("fd flags %d: %v", flags, errno)
			}
			status, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFL, 0)
			if errno != 0 || status&syscall.O_NONBLOCK == 0 {
				t.Fatalf("fd status %d: %v", status, errno)
			}

			// The pollable original is closed before returning the shard's fd.
			// Delayed pending-handshake cleanup cannot close that fd.
			if c.file != nil {
				if _, err := c.file.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("original os.File after release: %v", err)
				}
			}
			if _, err := c.releaseFD(); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("second release: %v", err)
			}
			_ = c.Close()
			if _, err := syscall.Write(peer, payload); err != nil {
				t.Fatal(err)
			}
			p := make([]byte, len(payload))
			n, err := syscall.Read(fd, p)
			if err != nil || n != len(payload) || !bytes.Equal(p, payload) {
				t.Fatalf("after release: %q, %v", p, err)
			}
		})
	}
}

func TestNativeHandshakeReadCancellation(t *testing.T) {
	for _, closeConn := range []bool{false, true} {
		t.Run(strconv.FormatBool(closeConn), func(t *testing.T) {
			c, _ := nativeTestPair(t)
			read := make(chan error, 1)
			go func() { _, err := c.Read(make([]byte, 1)); read <- err }()
			nativeTestWaitPollable(t, c)
			if closeConn {
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			} else if err := c.SetReadDeadline(time.Now()); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-read:
				if closeConn && !errors.Is(err, os.ErrClosed) {
					t.Fatalf("close: %v", err)
				}
				if !closeConn && !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("deadline: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("blocked handshake read")
			}
		})
	}
}

func TestNativeHandshakeWriteDeadlineAndPartial(t *testing.T) {
	c, peer := nativeTestPair(t)
	if err := syscall.SetsockoptInt(c.fd, syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
		t.Fatal(err)
	}
	if err := c.SetWriteDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	p := bytes.Repeat([]byte("abcdefgh"), 1<<17)
	n, err := c.Write(p)
	if !errors.Is(err, os.ErrDeadlineExceeded) || n <= 0 || n >= len(p) {
		t.Fatalf("partial write %d of %d: %v", n, len(p), err)
	}
	got := make([]byte, n)
	var received int
	for received < n {
		k, err := syscall.Read(peer, got[received:])
		if err != nil || k == 0 {
			t.Fatalf("read %d, %d: %v", received, k, err)
		}
		received += k
	}
	if !bytes.Equal(got, p[:n]) {
		t.Fatal("write duplicated or lost bytes")
	}
}

type nativeOpened struct {
	sockopts      []int
	local, remote string
}
type nativeEcho struct {
	echoEngineHandler
	opened chan nativeOpened
}

func (h nativeEcho) HandleOpen(c *Conn) {
	ec := c.conn.(*engineConn)
	s := nativeOpened{local: ec.LocalAddr().String(), remote: ec.RemoteAddr().String()}
	for _, o := range []acceptedTCPOption{
		{syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 0},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE, 0},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPINTVL, 0},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPCNT, 0},
		{syscall.SOL_SOCKET, syscall.SO_KEEPALIVE, 0},
	} {
		v, err := syscall.GetsockoptInt(ec.fd, o.level, o.option)
		if err != nil {
			v = -1
		}
		s.sockopts = append(s.sockopts, v)
	}
	h.opened <- s
}

func TestServeNativePipelinedAndTCPOptions(t *testing.T) {
	for name, config := range map[string]net.ListenConfig{
		"default":  {},
		"disabled": {KeepAlive: -1},
		"custom":   {KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 51 * time.Second, Interval: 19 * time.Second, Count: 3}},
	} {
		t.Run(name, func(t *testing.T) {
			ln, err := config.Listen(context.Background(), "tcp4", "0.0.0.0:0")
			if err != nil {
				t.Fatal(err)
			}
			h := nativeEcho{opened: make(chan nativeOpened, 2)}
			e, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1, Upgrader: Upgrader{Subprotocols: []string{"chat"}, Compression: true}})
			if err != nil {
				_ = ln.Close()
				t.Fatal(err)
			}
			defer e.Close()
			addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))
			// Queue both before serving: sampling from the first accepted TCP
			// connection must apply even to sockets already in the backlog.
			first, second := directTestDial(t, addr), directTestDial(t, addr)
			done := make(chan error, 1)
			go func() { done <- e.ServeNative(ln.(*net.TCPListener)) }()
			var want []int
			for _, c := range []net.Conn{first, second} {
				req := directTestRequest(addr, "Sec-WebSocket-Protocol: chat\r\nSec-WebSocket-Extensions: permessage-deflate\r\n")
				p := []byte("native")
				data := append([]byte(req), frameBytes(true, frame.OpBinary, true, p)...)
				if _, err := c.Write(data); err != nil {
					t.Fatal(err)
				}
				br := bufio.NewReader(c)
				resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
				if err != nil {
					t.Fatal(err)
				}
				if resp.StatusCode != 101 || resp.Header.Get("Sec-Websocket-Protocol") != "chat" || resp.Header.Get("Sec-Websocket-Extensions") == "" {
					t.Fatalf("handshake: %+v", resp)
				}
				select {
				case opened := <-h.opened:
					if c == first {
						want = opened.sockopts
					} else if !reflect.DeepEqual(want, opened.sockopts) {
						t.Fatalf("native TCP options %v; Go AcceptTCP %v", opened.sockopts, want)
					}
					if opened.local != c.RemoteAddr().String() || opened.remote != c.LocalAddr().String() {
						t.Fatalf("endpoints: %+v vs %s %s", opened, c.LocalAddr(), c.RemoteAddr())
					}
				case <-time.After(time.Second):
					t.Fatal("missing open")
				}
				ws := newConn(c, br, false, connOpts{compression: true, maxMessageSize: 4096})
				typ, echo, err := ws.ReadMessage()
				if err != nil || typ != Binary || !bytes.Equal(echo, p) {
					t.Fatalf("pipelined echo %d %q: %v", typ, echo, err)
				}
			}
			partial := directTestDial(t, addr)
			_, _ = io.WriteString(partial, "GET / HTTP/1.1\r\n")
			until := time.Now().Add(time.Second)
			for !nativeTestWaitingOn(e, partial.LocalAddr().String()) {
				if time.Now().After(until) {
					t.Fatal("missing pending handshake")
				}
				time.Sleep(time.Millisecond)
			}
			_ = e.Close()
			if err := <-done; !errors.Is(err, net.ErrClosed) {
				t.Fatalf("ServeNative: %v", err)
			}
			if e.Count() != 0 {
				t.Fatalf("after close: %d", e.Count())
			}
			for _, c := range []net.Conn{first, second, partial} {
				if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("connection remained open: %v", err)
				}
			}
		})
	}
}

// nativeTestWaitingOn identifies this precise partial client after it parked
// in a deadline-backed read, independently of other handshakes finishing.
func nativeTestWaitingOn(e *Engine, remote string) bool {
	e.listenerMu.Lock()
	defer e.listenerMu.Unlock()
	for listener := range e.listeners {
		listener.mu.Lock()
		for pending := range listener.pending {
			if c, ok := pending.(*nativeHandshakeConn); ok && c.RemoteAddr().String() == remote {
				c.mu.Lock()
				waiting := c.file != nil
				c.mu.Unlock()
				listener.mu.Unlock()
				return waiting
			}
		}
		listener.mu.Unlock()
	}
	return false
}

func TestServeNativeOriginalListenerClose(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.ServeNative(ln.(*net.TCPListener)) }()
	addr := ln.Addr().String()
	warmup := directTestDial(t, addr)
	_ = warmup.Close()
	rejected := directTestDial(t, addr)
	if _, err := io.WriteString(rejected, directTestRequest(addr, "Origin: http://other.invalid\r\n")); err != nil {
		t.Fatal(err)
	}
	rejection, err := http.ReadResponse(bufio.NewReader(rejected), &http.Request{Method: "GET"})
	if err != nil || rejection.StatusCode != http.StatusForbidden {
		t.Fatalf("origin: %v, %v", rejection, err)
	}
	_ = rejection.Body.Close()

	live := directTestDial(t, addr)
	if _, err := io.WriteString(live, directTestRequest(addr, "")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(live)
	resp, err := http.ReadResponse(br, &http.Request{Method: "GET"})
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("handshake: %v, %v", resp, err)
	}
	p := frameBytes(true, frame.OpBinary, true, []byte("ok"))
	if _, err := live.Write(p); err != nil {
		t.Fatal(err)
	}
	if got := directTestReadFrame(t, br); string(got) != "ok" {
		t.Fatalf("before listener close: %q", got)
	}
	_ = ln.Close()
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("ServeNative: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("closing original listener did not interrupt native accept")
	}
	if _, err := live.Write(p); err != nil {
		t.Fatal(err)
	}
	if got := directTestReadFrame(t, br); string(got) != "ok" {
		t.Fatalf("after listener close: %q", got)
	}
}
