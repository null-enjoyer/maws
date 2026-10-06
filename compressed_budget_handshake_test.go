package maws

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

func TestUpgraderCompressedMessageBudget(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 128)
	comp := flushPerByte(t, src)
	for _, tc := range []struct {
		name   string
		limit  int64
		reject bool
	}{
		{name: "default"},
		{name: "negative default", limit: -1},
		{name: "exact", limit: int64(len(comp))},
		{name: "too small", limit: int64(len(comp) - 1), reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := Upgrader{Compression: true, MaxMessageSize: int64(len(src)), MaxCompressedMessageSize: tc.limit}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := up.Upgrade(w, r)
				if err != nil {
					return
				}
				defer c.CloseNow()
				if typ, data, err := c.ReadMessage(); err == nil {
					_ = c.WriteMessage(typ, data)
				}
			}))
			defer srv.Close()
			checkServerCompressedBudget(t, srv.URL, src, comp, tc.reject)
		})
	}
}

func checkServerCompressedBudget(t *testing.T, rawURL string, src, comp []byte, reject bool) {
	t.Helper()
	d := Dialer{Compression: true}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := d.Dial(ctx, httpToWS(rawURL))
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	wire := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes()
	if _, err := c.NetConn().Write(wire); err != nil {
		t.Fatal(err)
	}
	_, got, err := c.ReadMessage()
	if reject {
		if CloseStatus(err) != StatusMessageTooBig {
			t.Fatalf("peer error = %v, want close 1009", err)
		}
	} else if err != nil || !bytes.Equal(got, src) {
		t.Fatalf("echo = %d bytes, %v", len(got), err)
	}
}

func TestDialerCompressedMessageBudget(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 128)
	comp := flushPerByte(t, src)
	for _, tc := range []struct {
		name   string
		limit  int64
		reject bool
	}{
		{name: "default"},
		{name: "negative default", limit: -1},
		{name: "exact", limit: int64(len(comp))},
		{name: "too small", limit: int64(len(comp) - 1), reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := Upgrader{Compression: true}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := up.Upgrade(w, r)
				if err != nil {
					return
				}
				defer c.CloseNow()
				wire := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), payload: comp}.bytes()
				_, _ = c.NetConn().Write(wire)
			}))
			defer srv.Close()
			d := Dialer{Compression: true, MaxMessageSize: int64(len(src)), MaxCompressedMessageSize: tc.limit}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, _, err := d.Dial(ctx, httpToWS(srv.URL))
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseNow()
			_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, got, err := c.ReadMessage()
			if tc.reject {
				if !errors.Is(err, errReadLimit) {
					t.Fatalf("client error = %v, want read limit", err)
				}
			} else if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("read = %d bytes, %v", len(got), err)
			}
		})
	}
}
