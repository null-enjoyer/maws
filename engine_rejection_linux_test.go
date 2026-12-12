//go:build linux

package maws

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/epoll"
	"github.com/null-enjoyer/maws/internal/proto"
)

func TestEngineRejectionSurvivesBackpressure(t *testing.T) {
	poller, err := epoll.New()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fds[1])
	ln := new(engineListener)
	ln.loopPending.Add(1)
	ln.wg.Add(1)
	h := &engineHandshake{ln: ln, fd: fds[0]}
	s := &shard{poller: poller, nShards: 1, hsBudget: engineHandshakeBudget}
	s.addHandshake(h)
	defer s.dropHandshakes(nil)
	if s.hsCount != 1 {
		t.Fatal("handshake not registered")
	}
	if err := syscall.SetsockoptInt(h.fd, syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
		t.Fatal(err)
	}
	// Force a short write, then retry before the peer makes room
	want := bytes.Repeat([]byte("HTTP/1.1 400 Bad Request\r\n"), 1024)
	s.writeRejection(h, bytes.Clone(want))
	pending := len(h.resp)
	if pending == 0 || pending >= len(want) {
		t.Fatalf("expected partial write, pending=%d", pending)
	}
	ready := epoll.Ready{FD: h.fd, Events: epoll.Writable}
	s.handshakeReady(ready)
	if len(h.resp) != pending {
		t.Fatal("blocked write lost pending bytes")
	}
	var got bytes.Buffer
	buf := make([]byte, 16384)
	for {
		n, err := syscall.Read(fds[1], buf)
		if errors.Is(err, syscall.EAGAIN) {
			if h.done || s.hsBudget <= 0 {
				t.Fatal("rejection stalled")
			}
			s.handshakeReady(ready)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		got.Write(buf[:n])
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("wrong rejection, received %d of %d bytes", got.Len(), len(want))
	}
	if s.hsCount != 0 || ln.loopPending.Load() != 0 || !h.done {
		t.Fatal("handshake still pending after flush")
	}
}

func TestEngineHandlerRejectsTLS(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	w := httptest.NewRecorder()
	e.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "https://example.org/ws", nil))
	if w.Code != http.StatusBadRequest || !bytes.Contains(w.Body.Bytes(), []byte("TLS")) {
		t.Fatalf("got %d %q", w.Code, w.Body)
	}
}

func TestEngineTransportRestrictions(t *testing.T) {
	ec := new(engineConn)
	c := newConn(ec, nil, true, connOpts{})
	nc := c.NetConn()
	if _, err := nc.Read(make([]byte, 1)); !errors.Is(err, errEngineNoRead) {
		t.Fatalf("read: %v", err)
	}
	for _, set := range []func(time.Time) error{nc.SetDeadline, c.SetReadDeadline, c.SetWriteDeadline} {
		if err := set(time.Now()); !errors.Is(err, errEngineDeadline) {
			t.Fatalf("deadline: %v", err)
		}
	}
}

func TestEngineWriteQueueAfterClose(t *testing.T) {
	ec := &engineConn{shard: &shard{e: &Engine{}}, epolloutArmed: true, wq: []byte{0x82, 0}}
	closeHeader := []byte{0x88, 0}
	if _, err := ec.writeFrame(closeHeader, nil); err != nil {
		t.Fatal(err)
	}
	for _, header := range [][]byte{closeHeader, {0x82, 0}} {
		if n, err := ec.writeFrame(header, nil); n != 0 || !errors.Is(err, errCloseSent) {
			t.Fatalf("write after close: %d %v", n, err)
		}
	}
	if err := ec.queueClose(ec.connOf(), nil); !errors.Is(err, errCloseSent) {
		t.Fatalf("queued duplicate close: %v", err)
	}
	if !bytes.Equal(ec.wq, []byte{0x82, 0, 0x88, 0}) {
		t.Fatalf("unexpected queue: %x", ec.wq)
	}
}

func TestEngineWriteQueueLimitBeforeAndDuringBacklog(t *testing.T) {
	for _, backlog := range [][]byte{nil, {0x82, 0}} {
		s := &shard{e: &Engine{wqLimit: 4}}
		s.stopping.Store(true)
		ec := &engineConn{fd: -1, shard: s, wq: backlog}
		data := []byte("abc")
		if len(backlog) > 0 {
			data = data[:2]
		}
		if n, err := ec.writeFrame([]byte{0x82, byte(len(data))}, data); n != 0 || !errors.Is(err, errEngineSlowConsumer) {
			t.Fatalf("write: %d %v", n, err)
		}
		if !bytes.Equal(ec.wq, backlog) {
			t.Fatal("partial frame queued on overflow")
		}
	}
}

func TestEngineDrainAfterBackpressure(t *testing.T) {
	poller, err := epoll.New()
	if err != nil {
		t.Fatal(err)
	}
	defer poller.Close()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fds[1])
	s := &shard{e: &Engine{}, nShards: 1, poller: poller}
	ec := &engineConn{shard: s, fd: fds[0]}
	s.setConn(ec)
	s.count = 1
	defer s.teardown(ec, nil)
	if err := poller.Add(ec.fd, epoll.Readable); err != nil {
		t.Fatal(err)
	}
	if err := syscall.SetsockoptInt(ec.fd, syscall.SOL_SOCKET, syscall.SO_SNDBUF, 4096); err != nil {
		t.Fatal(err)
	}
	block := make([]byte, 4096)
	queued := 0
	for {
		n, err := syscall.Write(ec.fd, block)
		if err == syscall.EAGAIN {
			break
		}
		if err != nil || n <= 0 {
			t.Fatalf("fill send buffer: %d %v", n, err)
		}
		queued += n
	}
	payload := []byte("last")
	if _, err := ec.writeFrame([]byte{0x82, 4}, payload); err != nil {
		t.Fatal(err)
	}
	clear(payload)
	if err := ec.engineClose(StatusNormalClosure, ""); err != nil {
		t.Fatal(err)
	}
	s.linger(ec)
	if ec.tornDown.Load() {
		t.Fatal("closed before flushing queue")
	}
	for queued > 0 {
		n, err := syscall.Read(fds[1], block)
		if err != nil || n <= 0 {
			t.Fatalf("drain socket: %d %v", n, err)
		}
		queued -= n
	}
	s.onWritable(ec)
	if !ec.tornDown.Load() || s.count != 0 {
		t.Fatal("connection not released after flush")
	}
	n, err := syscall.Read(fds[1], block)
	if err != nil || !bytes.Equal(block[:n], []byte{0x82, 4, 'l', 'a', 's', 't', 0x88, 2, 3, 232}) {
		t.Fatalf("final data and close: %d bytes, %v", n, err)
	}
	if _, err := ec.writeFrame([]byte{0x82, 0}, nil); !errors.Is(err, errEngineConnClosed) {
		t.Fatalf("write after teardown: %v", err)
	}
}

func TestEngineHandshakeSplitHeaderAndPeerDisconnect(t *testing.T) {
	for _, split := range []bool{false, true} {
		poller, err := epoll.New()
		if err != nil {
			t.Fatal(err)
		}
		defer poller.Close()
		fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer syscall.Close(fds[1])
		ln := &engineListener{headerLimit: engineHeaderLimit}
		ln.wg.Add(1)
		ln.loopPending.Add(1)
		h := &engineHandshake{ln: ln, fd: fds[0]}
		s := &shard{e: &Engine{}, poller: poller, nShards: 1, readBuf: make([]byte, 128)}
		s.addHandshake(h)
		defer s.dropHandshakes(nil)
		s.readHandshake(h)
		if split {
			prefix := []byte("GET / HTTP/1.1\r\nHost: localhost\r\nX-Long: ")
			prefix = append(prefix, bytes.Repeat([]byte("x"), engineHandshakeMinBuf+256)...)
			if n, err := syscall.Write(fds[1], prefix); err != nil || n != len(prefix) {
				t.Fatalf("write: %d %v", n, err)
			}
			for len(h.buf) < len(prefix) {
				before := len(h.buf)
				s.readHandshake(h)
				if len(h.buf) <= before {
					t.Fatal("split header stopped progressing")
				}
			}
			s.readHandshake(h)
			if !bytes.Equal(h.buf, prefix) {
				t.Fatal("lost partial header while waiting for data")
			}
		}
		if err := syscall.Shutdown(fds[1], syscall.SHUT_RDWR); err != nil {
			t.Fatal(err)
		}
		s.readHandshake(h)
		if !h.done || s.hsCount != 0 || ln.loopPending.Load() != 0 {
			t.Fatal("disconnected peer still pending")
		}
	}
}

func TestEngineFailedVectoredWriteIsTerminal(t *testing.T) {
	ec := &engineConn{shard: &shard{e: &Engine{}}, fd: -1}
	c := ec.connOf()
	err := c.WriteMessage(Binary, make([]byte, writevThreshold))
	if !errors.Is(err, syscall.EBADF) {
		t.Fatalf("vectored write: %v", err)
	}
	if got := c.WriteMessage(Text, nil); got != err {
		t.Fatalf("terminal error changed to %v", got)
	}
	if got := ec.queueClose(c, nil); !errors.Is(got, syscall.EBADF) {
		t.Fatalf("close: %v", got)
	}
}

func TestEngineSuppressesCallbacksAfterLocalClose(t *testing.T) {
	ec := &engineConn{shard: &shard{e: &Engine{}}}
	ec.shard.stopping.Store(true)
	if err := ec.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ec.Message(proto.Text, []byte("late")); err != nil {
		t.Fatal(err)
	}
	if err := ec.Control(proto.Ping, nil); err != nil {
		t.Fatal(err)
	}
	if ec.conn != nil {
		t.Fatal("late callback materialized a connection")
	}
}

func TestEngineCloseWriteFailureReleasesConnection(t *testing.T) {
	for _, cause := range []error{&proto.CloseError{Code: 1000}, &proto.ProtocolError{Status: 1002, Reason: "bad frame"}} {
		fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK, 0)
		if err != nil {
			t.Fatal(err)
		}
		s := &shard{e: &Engine{}, nShards: 1, count: 1}
		ec := &engineConn{shard: s, fd: fds[0]}
		s.setConn(ec)
		defer s.teardown(ec, nil)
		syscall.Close(fds[1])
		s.handleParseErr(ec, cause)
		if !ec.tornDown.Load() || s.count != 0 || ec.closeCause == nil {
			t.Fatalf("teardown on %v: count %d, cause %v", cause, s.count, ec.closeCause)
		}
		s.linger(ec)
		if s.count != 0 {
			t.Fatal("repeated teardown")
		}
	}
}
