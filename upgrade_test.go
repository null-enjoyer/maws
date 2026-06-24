package ws

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/null-enjoyer/maws/internal/httphead"
)

// dialWS performs a client handshake against rawURL and returns a client *Conn
// plus the handshake response. It offers the given subprotocols, if any.
func dialWS(t *testing.T, rawURL string, subprotocols ...string) (*Conn, *http.Response) {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	key, err := httphead.GenerateKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	path := u.Path
	if path == "" {
		path = "/"
	}
	var b strings.Builder
	b.WriteString("GET " + path + " HTTP/1.1\r\n")
	b.WriteString("Host: " + u.Host + "\r\n")
	b.WriteString("Upgrade: websocket\r\n")
	b.WriteString("Connection: Upgrade\r\n")
	b.WriteString("Sec-WebSocket-Key: " + key + "\r\n")
	b.WriteString("Sec-WebSocket-Version: 13\r\n")
	if len(subprotocols) > 0 {
		b.WriteString("Sec-WebSocket-Protocol: " + strings.Join(subprotocols, ", ") + "\r\n")
	}
	b.WriteString("\r\n")
	if _, err := conn.Write([]byte(b.String())); err != nil {
		t.Fatalf("write handshake: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	sub := resp.Header.Get("Sec-WebSocket-Protocol")
	client := newConn(conn, br, false, connOpts{subprotocol: sub, maxMessageSize: defaultMaxMessageSize})
	t.Cleanup(func() { _ = conn.Close() })
	return client, resp
}

func TestUpgradeSuccess(t *testing.T) {
	u := &Upgrader{Subprotocols: []string{"chat", "echo"}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := u.Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.CloseNow()
		if c.Subprotocol() != "echo" {
			t.Errorf("server Subprotocol = %q, want echo", c.Subprotocol())
		}
		typ, data, err := c.ReadMessage()
		if err != nil {
			return
		}
		_ = c.WriteMessage(typ, data)
	}))
	defer srv.Close()

	client, resp := dialWS(t, srv.URL, "echo")
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		t.Fatalf("Upgrade header = %q", resp.Header.Get("Upgrade"))
	}
	if !strings.EqualFold(resp.Header.Get("Connection"), "Upgrade") {
		t.Fatalf("Connection header = %q", resp.Header.Get("Connection"))
	}
	if resp.Header.Get("Sec-WebSocket-Accept") == "" {
		t.Fatalf("missing Sec-WebSocket-Accept")
	}
	if client.Subprotocol() != "echo" {
		t.Fatalf("client Subprotocol = %q, want echo", client.Subprotocol())
	}

	// Round-trip through the upgraded connection.
	if err := client.WriteMessage(Text, []byte("hello")); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}
	typ, data, err := client.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if typ != Text || string(data) != "hello" {
		t.Fatalf("echo = (%d, %q), want (Text, hello)", typ, data)
	}
}

// newUpgradeRequest builds an otherwise-valid upgrade request that the table
// tests then break in one specific way.
func newUpgradeRequest(t *testing.T) *http.Request {
	t.Helper()
	key, err := httphead.GenerateKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", key)
	return r
}

func TestUpgradeRejections(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*http.Request)
		status int
	}{
		{"method", func(r *http.Request) { r.Method = http.MethodPost }, http.StatusMethodNotAllowed},
		{"connection", func(r *http.Request) { r.Header.Del("Connection") }, http.StatusBadRequest},
		{"upgrade", func(r *http.Request) { r.Header.Del("Upgrade") }, http.StatusBadRequest},
		{"version", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "12") }, http.StatusBadRequest},
		{"key", func(r *http.Request) { r.Header.Del("Sec-WebSocket-Key") }, http.StatusBadRequest},
		{"origin", func(r *http.Request) { r.Header.Set("Origin", "http://evil.example") }, http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newUpgradeRequest(t)
			tc.mutate(r)
			rec := httptest.NewRecorder()
			u := &Upgrader{}
			c, err := u.Upgrade(rec, r)
			if err == nil || c != nil {
				t.Fatalf("Upgrade succeeded, want rejection")
			}
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			var he *HandshakeError
			if !asHandshakeError(err, &he) {
				t.Fatalf("err = %T, want *HandshakeError", err)
			}
		})
	}
}

func TestUpgradeOriginPatterns(t *testing.T) {
	// "*" allows any origin.
	r := newUpgradeRequest(t)
	r.Header.Set("Origin", "http://other.example")
	rec := httptest.NewRecorder()
	u := &Upgrader{OriginPatterns: []string{"*"}}
	if _, err := u.Upgrade(rec, r); err == nil {
		t.Fatalf("expected hijack failure (recorder has no Hijacker), got nil error")
	} else if rec.Code == http.StatusForbidden {
		t.Fatalf("origin '*' should be allowed, got 403")
	}

	// Explicit host pattern allows a matching origin and rejects others.
	r2 := newUpgradeRequest(t)
	r2.Header.Set("Origin", "http://app.example.com")
	rec2 := httptest.NewRecorder()
	u2 := &Upgrader{OriginPatterns: []string{"*.example.com"}}
	if _, err := u2.Upgrade(rec2, r2); err != nil && rec2.Code == http.StatusForbidden {
		t.Fatalf("origin app.example.com should match *.example.com")
	}

	r3 := newUpgradeRequest(t)
	r3.Header.Set("Origin", "http://app.evil.com")
	rec3 := httptest.NewRecorder()
	u3 := &Upgrader{OriginPatterns: []string{"*.example.com"}}
	if _, err := u3.Upgrade(rec3, r3); err == nil || rec3.Code != http.StatusForbidden {
		t.Fatalf("origin app.evil.com should be rejected, status %d err %v", rec3.Code, err)
	}
}

// asHandshakeError is a tiny errors.As wrapper kept local to avoid importing
// errors just for the table test.
func asHandshakeError(err error, target **HandshakeError) bool {
	he, ok := err.(*HandshakeError)
	if ok {
		*target = he
	}
	return ok
}
