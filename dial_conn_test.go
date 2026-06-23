package ws

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

// TestDialConn exercises DialConn: the client handshake performed over a
// caller-supplied, already-connected net.Conn (no TCP dial or TLS wrap). It backs
// the gorilla NewClient / gws NewClientFromConn compatibility shims.
func TestDialConn(t *testing.T) {
	srv := echoUpgradeServer(t, false)

	nc, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}

	d := &Dialer{HandshakeTimeout: 5 * time.Second}
	c, resp, err := d.DialConn(context.Background(), nc, httpToWS(srv.URL))
	if err != nil {
		t.Fatalf("DialConn: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	defer c.CloseNow()

	// A masked client write echoed back proves the handshake-over-conn produced a
	// correct client-mode Conn (an unmasked frame would be rejected by the server).
	if err := c.WriteMessage(Text, []byte("over-conn")); err != nil {
		t.Fatalf("write: %v", err)
	}
	typ, data, err := c.ReadMessage()
	if err != nil || typ != Text || string(data) != "over-conn" {
		t.Fatalf("echo = (%d,%q,%v), want (Text,\"over-conn\",nil)", typ, data, err)
	}
}
