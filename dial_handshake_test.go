package maws

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestBuildRequestRejectsInjection(t *testing.T) {
	cases := []struct {
		name string
		d    *Dialer
	}{
		{"host-crlf", &Dialer{Host: "example.com\r\nX-Evil: 1"}},
		{"host-lf", &Dialer{Host: "example.com\nX-Evil: 1"}},
		{"host-nul", &Dialer{Host: "example\x00.com"}},
		{"subprotocol-crlf", &Dialer{Subprotocols: []string{"chat\r\nX-Evil: 1"}}},
		{"subprotocol-space", &Dialer{Subprotocols: []string{"bad token"}}},
		{"header-name-bad", &Dialer{Header: http.Header{"X Bad": {"v"}}}},
		{"header-value-crlf", &Dialer{Header: http.Header{"X-Custom": {"a\r\nX-Evil: 1"}}}},
		{"header-value-nul", &Dialer{Header: http.Header{"X-Custom": {"a\x00b"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			host := tc.d.Host
			if host == "" {
				host = "example.com"
			}
			if _, err := tc.d.buildRequest("/", host, "dGhlIHNhbXBsZSBub25jZQ=="); err == nil {
				t.Fatal("buildRequest accepted an injected value, want error")
			}
		})
	}
}

func TestBuildRequestValidRequest(t *testing.T) {
	d := &Dialer{
		Subprotocols: []string{"chat", "superchat"},
		Header:       http.Header{"X-Custom": {"value-1", "value-2"}},
	}
	raw, err := d.buildRequest("/path", "example.com", "dGhlIHNhbXBsZSBub25jZQ==")
	if err != nil {
		t.Fatalf("buildRequest: %v", err)
	}
	s := string(raw)
	for _, want := range []string{
		"GET /path HTTP/1.1\r\n",
		"Host: example.com\r\n",
		"Sec-WebSocket-Protocol: chat, superchat\r\n",
		"X-Custom: value-1\r\n",
		"X-Custom: value-2\r\n",
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("request missing %q in:\n%s", want, s)
		}
	}
	if !strings.HasSuffix(s, "\r\n\r\n") {
		t.Fatalf("request not terminated with a blank line:\n%s", s)
	}
}

func TestValidTokenAndHeaderValue(t *testing.T) {
	goodTokens := []string{"chat", "permessage-deflate", "a.b_c~1", "X-Custom"}
	for _, tok := range goodTokens {
		if !validToken(tok) {
			t.Errorf("validToken(%q) = false, want true", tok)
		}
	}
	badTokens := []string{"", "a b", "a\tb", "a\r", "a\n", "a:b", "a,b", "a\x00"}
	for _, tok := range badTokens {
		if validToken(tok) {
			t.Errorf("validToken(%q) = true, want false", tok)
		}
	}
	if !validHeaderValue("a normal value\twith tab") {
		t.Error("validHeaderValue rejected a benign value")
	}
	for _, v := range []string{"bad\r", "bad\n", "bad\x00", "bad\x7f", "bad\x1f"} {
		if validHeaderValue(v) {
			t.Errorf("validHeaderValue(%q) = true, want false", v)
		}
	}
}

// TestDialConnClearsDeadlineOnFailure verifies that a handshake failure over a
// caller-owned transport leaves the conn open with its handshake deadline
// cleared, so the caller can reuse the conn without tripping a stale deadline
func TestDialConnClearsDeadlineOnFailure(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	// Server responds fast with a non-101 so finishHandshake fails well before
	// the handshake deadline elapses
	go func() {
		buf := make([]byte, 4096)
		_, _ = server.Read(buf)
		_, _ = server.Write([]byte("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"))
	}()

	handshakeTimeout := 150 * time.Millisecond
	d := &Dialer{HandshakeTimeout: handshakeTimeout}
	c, _, err := d.DialConn(context.Background(), client, "ws://example.com/")
	if err == nil {
		c.CloseNow()
		t.Fatal("DialConn succeeded, want handshake failure")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want a handshake error not a deadline error", err)
	}

	// Let the original handshake deadline pass. Do not set a new one: if the
	// stale deadline survived, the following write fails with i/o timeout
	time.Sleep(handshakeTimeout + 100*time.Millisecond)

	go func() {
		buf := make([]byte, 64)
		_, _ = server.Read(buf)
	}()
	done := make(chan error, 1)
	go func() {
		_, werr := client.Write([]byte("still-open"))
		done <- werr
	}()
	select {
	case werr := <-done:
		if werr != nil {
			t.Fatalf("write after failed handshake: %v (stale deadline not cleared, or conn closed)", werr)
		}
	case <-time.After(time.Second):
		t.Fatal("write did not complete")
	}
}
