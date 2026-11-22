//go:build linux

package maws

import (
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

func TestIdlePoll(t *testing.T) {
	full := time.Now().Add(-enginePollTimeoutMs * time.Millisecond)
	cases := []struct {
		name    string
		timeout int
		parked  time.Time
		n       int
		ran     bool
		want    bool
	}{
		{"full tick", enginePollTimeoutMs, full, 0, false, true},
		{"events", enginePollTimeoutMs, full, 1, false, false},
		{"tasks", enginePollTimeoutMs, full, 0, true, false},
		{"early return", enginePollTimeoutMs, time.Now(), 0, false, false},
		{"spin poll", 0, full, 0, false, false},
		{"shorter timeout", enginePollTimeoutMs / 2, full, 0, false, false},
	}
	for _, c := range cases {
		if got := idlePoll(c.timeout, c.parked, c.n, c.ran); got != c.want {
			t.Errorf("%s: idlePoll = %v, want %v", c.name, got, c.want)
		}
	}
}

type countHandler struct{ n atomic.Int64 }

func (h *countHandler) Handle(*Conn, MessageType, []byte) error {
	h.n.Add(1)
	return nil
}

func maskedFrame(op frame.Opcode, payload []byte) []byte {
	key := [4]byte{1, 2, 3, 4}
	var hb [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hb[:], frame.Header{FIN: true, Opcode: op, Length: int64(len(payload)), Masked: true, MaskKey: key})
	if err != nil {
		panic(err)
	}
	body := append([]byte(nil), payload...)
	frame.Mask(key, 0, body)
	return append(hb[:n:n], body...)
}

// A split message is reassembled in a buffer from the shard lender, which keeps
// it for reuse while the shard is busy and releases it once the shard idles
func TestEngineLenderRetainsUntilIdle(t *testing.T) {
	h := &countHandler{}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(eng.Handler())
	defer func() { srv.Close(); _ = eng.Close() }()
	s := eng.shards[0]
	retained := func() int {
		done := make(chan int)
		s.enqueue(func() { done <- s.lender.Retained() })
		return <-done
	}
	waitFor := func(n int64) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for h.n.Load() < n {
			if time.Now().After(deadline) {
				t.Fatalf("delivered %d, want %d", h.n.Load(), n)
			}
			time.Sleep(time.Millisecond)
		}
	}

	c := dialRawWS(t, srv.URL)
	msg := maskedFrame(frame.OpBinary, make([]byte, 64<<10))
	if _, err := c.Write(msg[:len(msg)/2]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := c.Write(msg[len(msg)/2:]); err != nil {
		t.Fatal(err)
	}
	waitFor(1)
	if got := retained(); got != 64<<10 {
		t.Fatalf("after a split message the lender keeps %d, want %d", got, 64<<10)
	}
	// Traffic gaps longer than one poll tick keep breaking the idle streak
	tiny := maskedFrame(frame.OpBinary, []byte("x"))
	for i := range 12 {
		time.Sleep(150 * time.Millisecond)
		if _, err := c.Write(tiny); err != nil {
			t.Fatal(err)
		}
		waitFor(int64(2 + i))
	}
	if got := retained(); got != 64<<10 {
		t.Fatalf("intermittent traffic trimmed the lender to %d", got)
	}
	time.Sleep(3 * time.Second)
	if got := retained(); got != 0 {
		t.Fatalf("idle shard still keeps %d", got)
	}
}
