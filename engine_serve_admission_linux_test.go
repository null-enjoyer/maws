//go:build linux

package maws

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

type admissionAddresses struct {
	local, remote net.Addr
}

type admissionAddressHandler struct {
	opened chan admissionAddresses
}

func (h *admissionAddressHandler) HandleOpen(c *Conn) {
	h.opened <- admissionAddresses{c.NetConn().LocalAddr(), c.NetConn().RemoteAddr()}
}

func (h *admissionAddressHandler) Handle(c *Conn, mt MessageType, data []byte) error {
	return c.WriteMessage(mt, data)
}

type admissionAddressListener struct {
	*net.TCPListener
	accepted chan admissionAddresses
}

func (l *admissionAddressListener) Accept() (net.Conn, error) {
	c, err := l.TCPListener.Accept()
	if err == nil {
		l.accepted <- admissionAddresses{c.LocalAddr(), c.RemoteAddr()}
	}
	return c, err
}

func TestEngineServeAdmissionAddresses(t *testing.T) {
	for _, tc := range []struct{ network, address string }{
		{"tcp4", "127.0.0.1:0"},
		{"tcp6", "[::1]:0"},
	} {
		t.Run(tc.network, func(t *testing.T) {
			addr, err := net.ResolveTCPAddr(tc.network, tc.address)
			if err != nil {
				t.Fatal(err)
			}
			ln, err := net.ListenTCP(tc.network, addr)
			if err != nil {
				if tc.network == "tcp6" {
					t.Skipf("IPv6 unavailable: %v", err)
				}
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ln.Close() })
			h := &admissionAddressHandler{opened: make(chan admissionAddresses, 1)}
			e, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			listener := &admissionAddressListener{ln, make(chan admissionAddresses, 1)}
			done := make(chan error, 1)
			go func() { done <- e.Serve(listener) }()
			peer := directTestDial(t, ln.Addr().String())
			req := directTestRequest(ln.Addr().String(), "Origin: http://"+ln.Addr().String()+"\r\n")
			packet := append([]byte(req), frameBytes(true, frame.OpBinary, true, []byte("first"))...)
			if _, err := peer.Write(packet); err != nil {
				t.Fatal(err)
			}
			br := bufio.NewReader(peer)
			resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
			if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("handshake: %v, %v", resp, err)
			}
			var opened admissionAddresses
			select {
			case opened = <-h.opened:
			case <-time.After(time.Second):
				t.Fatal("open callback missing")
			}
			accepted := <-listener.accepted
			if _, ok := opened.local.(*net.TCPAddr); !ok {
				t.Fatalf("local address type: %T", opened.local)
			}
			if _, ok := opened.remote.(*net.TCPAddr); !ok {
				t.Fatalf("remote address type: %T", opened.remote)
			}
			if opened.local.String() != accepted.local.String() || opened.remote.String() != accepted.remote.String() {
				t.Fatalf("addresses changed: got %+v, accepted %+v", opened, accepted)
			}
			if opened.local.String() != peer.RemoteAddr().String() || opened.remote.String() != peer.LocalAddr().String() {
				t.Fatalf("addresses do not match peer endpoints: %+v", opened)
			}
			if got := string(directTestReadFrame(t, br)); got != "first" {
				t.Fatalf("pipelined echo = %q", got)
			}
			_ = e.Close()
			select {
			case err := <-done:
				if !errors.Is(err, net.ErrClosed) {
					t.Fatalf("Serve after Close: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("Serve did not return")
			}
		})
	}
}
