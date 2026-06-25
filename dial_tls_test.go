package maws

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func tlsEchoServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := &Upgrader{OriginPatterns: []string{"*"}}
		c, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			typ, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			if c.WriteMessage(typ, msg) != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func wssURL(srv *httptest.Server) string {
	return "wss://" + strings.TrimPrefix(srv.URL, "https://")
}

func TestDialWSS(t *testing.T) {
	srv := tlsEchoServer(t)

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	d := &Dialer{TLSConfig: &tls.Config{RootCAs: pool}}

	c, resp, err := d.Dial(context.Background(), wssURL(srv))
	if err != nil {
		t.Fatalf("Dial wss: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	defer c.CloseNow()

	if err := c.WriteMessage(Text, []byte("secure")); err != nil {
		t.Fatalf("write: %v", err)
	}
	typ, msg, err := c.ReadMessage()
	if err != nil || typ != Text || string(msg) != "secure" {
		t.Fatalf("echo = (%d,%q,%v), want (Text,\"secure\",nil)", typ, msg, err)
	}
}

func TestDialWSSUntrustedFails(t *testing.T) {
	srv := tlsEchoServer(t)

	d := &Dialer{}
	c, _, err := d.Dial(context.Background(), wssURL(srv))
	if err == nil {
		_ = c.CloseNow()
		t.Fatal("Dial wss to an untrusted cert succeeded, want a TLS verification error")
	}
}

func TestDialWSSInsecureSkipVerify(t *testing.T) {
	srv := tlsEchoServer(t)

	d := &Dialer{TLSConfig: &tls.Config{InsecureSkipVerify: true}}
	c, _, err := d.Dial(context.Background(), wssURL(srv))
	if err != nil {
		t.Fatalf("Dial wss (InsecureSkipVerify): %v", err)
	}
	defer c.CloseNow()
	if err := c.WriteMessage(Binary, []byte{1, 2, 3}); err != nil {
		t.Fatalf("write: %v", err)
	}
	typ, msg, err := c.ReadMessage()
	if err != nil || typ != Binary || string(msg) != string([]byte{1, 2, 3}) {
		t.Fatalf("echo = (%d,%v,%v)", typ, msg, err)
	}
}
