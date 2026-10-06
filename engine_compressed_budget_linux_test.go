//go:build linux

package maws

import (
	"bytes"
	"net/http/httptest"
	"testing"
)

func TestEngineCompressedMessageBudget(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 128)
	comp := flushPerByte(t, src)
	for _, tc := range []struct {
		name   string
		limit  int64
		reject bool
	}{
		{name: "default"},
		{name: "exact", limit: int64(len(comp))},
		{name: "too small", limit: int64(len(comp) - 1), reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := NewEngine(echoEngineHandler{}, EngineOptions{
				Workers:  1,
				Upgrader: Upgrader{Compression: true, MaxMessageSize: int64(len(src)), MaxCompressedMessageSize: tc.limit},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			srv := httptest.NewServer(e.Handler())
			defer srv.Close()
			checkServerCompressedBudget(t, srv.URL, src, comp, tc.reject)
		})
	}
}

func TestEngineCompressedReadLimitNoop(t *testing.T) {
	c := newEngineStyleConn()
	c.SetCompressedReadLimit(1)
	if c.connRead != nil {
		t.Fatal("setter allocated pull read state on an Engine connection")
	}
}
