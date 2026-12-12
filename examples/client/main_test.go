package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws"
)

func TestClientEcho(t *testing.T) {
	up := maws.Upgrader{Compression: true, Subprotocols: []string{"chat"}}
	received := make(chan string, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.CloseNow()
		_ = c.NetConn().SetDeadline(time.Now().Add(5 * time.Second))
		typ, msg, err := c.ReadMessage()
		if err != nil {
			return
		}
		received <- c.Subprotocol() + ":" + string(msg)
		if c.WriteMessage(typ, msg) != nil {
			return
		}
		_, _, _ = c.ReadMessage()
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := run(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{":hello from maws.Dial", "chat:hello from Dialer"} {
		if got := <-received; got != want {
			t.Fatalf("received %q, want %q", got, want)
		}
	}
}

func TestClientReportsDialError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, "ws://127.0.0.1:9001"); !errors.Is(err, context.Canceled) {
		t.Fatalf("dial error: %v", err)
	}
}
