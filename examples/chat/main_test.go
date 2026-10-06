//go:build linux

package main

import (
	"context"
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
