package main

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/null-enjoyer/maws"
)

func TestStreamingEchoAndShutdown(t *testing.T) {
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
	data := bytes.Repeat([]byte{0, 255, 1}, 32000)
	if err := c.WriteMessage(maws.Binary, data); err != nil {
		t.Fatal(err)
	}
	typ, got, err := c.ReadMessage()
	if err != nil || typ != maws.Binary || !bytes.Equal(got, data) {
		t.Fatalf("echo type %v, length %d, error %v", typ, len(got), err)
	}
	stop()
	_, _, err = c.ReadMessage()
	if maws.CloseStatus(err) != maws.StatusGoingAway {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("handler did not finish after close reply")
	}
}
