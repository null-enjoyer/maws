//go:build linux

package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/null-enjoyer/maws"
)

func TestServerStopsWithActiveClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- serve(serverCtx, ln) }()

	c, _, err := maws.Dial(ctx, "ws://"+ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	deadline, _ := ctx.Deadline()
	if err := c.NetConn().SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteMessage(maws.Text, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	typ, data, err := c.ReadMessage()
	if err != nil || typ != maws.Text || string(data) != "hello" {
		t.Fatalf("echo: %v %q %v", typ, data, err)
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("server did not stop")
	}
	if _, _, err := c.ReadMessage(); err == nil {
		t.Fatal("connection survived shutdown")
	}
}
