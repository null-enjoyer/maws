package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws"
)

func TestEchoNegotiatesCompression(t *testing.T) {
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

	for _, compress := range []bool{false, true} {
		d := maws.Dialer{Compression: compress, HandshakeTimeout: 5 * time.Second}
		c, resp, err := d.Dial(ctx, "ws://"+ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.CloseNow() })
		ext := resp.Header.Get("Sec-WebSocket-Extensions")
		if strings.Contains(ext, "permessage-deflate") != compress {
			t.Fatalf("compression=%t, negotiated %q", compress, ext)
		}
		if err := c.NetConn().SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{strings.Repeat("compress me ", 4096), "next message", ""} {
			if err := c.WriteMessage(maws.Text, []byte(want)); err != nil {
				t.Fatal(err)
			}
			typ, got, err := c.ReadMessage()
			if err != nil || typ != maws.Text || string(got) != want {
				t.Fatalf("compression=%t: echo type %v, length %d, error %v", compress, typ, len(got), err)
			}
		}
		if err := c.Close(maws.StatusNormalClosure, "done"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.ReadMessage(); maws.CloseStatus(err) != maws.StatusNormalClosure {
			t.Fatalf("peer close: %v", err)
		}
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
}
