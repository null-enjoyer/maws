//go:build linux

package maws

import (
	"io"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

func TestEngineClosedConnReleasesBuffers(t *testing.T) {
	h := &identityHandler{open: make(chan *Conn, 1), msg: make(chan *Conn, 1), closed: make(chan *Conn, 1)}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1, WriteQueueLimit: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()
	peer := dialRawWS(t, srv.URL)
	defer peer.Close()
	c := recvConn(t, h.open, "open")
	ec := c.conn.(*engineConn)
	if _, err := peer.Write(frameBytes(false, frame.OpBinary, true, make([]byte, 256<<10))); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(frameBytes(true, frame.OpPing, true, []byte("p"))); err != nil {
		t.Fatal(err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	pong := make([]byte, 3)
	if _, err := io.ReadFull(peer, pong); err != nil {
		t.Fatal(err)
	}
	ready := make(chan bool, 1)
	ec.shard.enqueue(func() {
		_ = syscall.SetsockoptInt(ec.fd, syscall.SOL_SOCKET, syscall.SO_SNDBUF, 8192)
		ready <- ec.parser != nil && ec.parser.InMessage()
	})
	select {
	case partial := <-ready:
		if !partial {
			t.Fatal("partial message not retained before disconnect")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shard did not inspect partial message")
	}
	if err := c.WriteMessage(Binary, make([]byte, 4<<20)); err != nil {
		t.Fatal(err)
	}
	ec.wmu.Lock()
	queued := len(ec.wq) - ec.woff
	ec.wmu.Unlock()
	if queued == 0 {
		t.Fatal("write queue did not reach backpressure")
	}
	_ = peer.Close()
	if got := recvConn(t, h.closed, "close"); got != c {
		t.Fatal("closed connection identity changed")
	}
	if ec.parser != nil {
		t.Fatal("closed connection retains its parser")
	}
	ec.wmu.Lock()
	capacity := cap(ec.wq)
	ec.wmu.Unlock()
	if capacity != 0 {
		t.Fatalf("closed connection retains %d queue bytes", capacity)
	}
	if err := c.WriteMessage(Binary, []byte("closed")); err == nil {
		t.Fatal("write after teardown succeeded")
	}
}
