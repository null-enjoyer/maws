//go:build linux

package main

import (
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws"
)

func TestBroadcastPreservesBackToBackSenderOrder(t *testing.T) {
	room := &chatRoom{conns: make(map[*maws.Conn]struct{})}
	eng, err := maws.NewEngine(room, maws.EngineOptions{Workers: 2, WriteQueueLimit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(eng.Handler())
	t.Cleanup(func() {
		srv.Close()
		_ = eng.Close()
	})

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	clients := make([]*maws.Conn, 3)
	for i := range clients {
		clients[i], _, err = maws.Dial(context.Background(), url)
		if err != nil {
			t.Fatalf("dial client %d: %v", i, err)
		}
		defer clients[i].CloseNow()
	}
	deadline := time.Now().Add(time.Second)
	for room.count() != len(clients) {
		if time.Now().After(deadline) {
			t.Fatalf("room has %d clients, want %d", room.count(), len(clients))
		}
		time.Sleep(time.Millisecond)
	}

	for _, msg := range []string{"first", "second"} {
		if err := clients[0].WriteMessage(maws.Text, []byte(msg)); err != nil {
			t.Fatalf("send %q: %v", msg, err)
		}
	}
	for i, client := range clients[1:] {
		if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"first", "second"} {
			_, got, err := client.ReadMessage()
			if err != nil {
				t.Fatalf("recipient %d read: %v", i, err)
			}
			if string(got) != want {
				t.Fatalf("recipient %d got %q, want %q", i, got, want)
			}
		}
	}
}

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
