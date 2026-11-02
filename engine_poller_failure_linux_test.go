//go:build linux

package maws

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func serverSocketFDsForPeer(t *testing.T, peer net.Conn) []int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	localPort := peer.RemoteAddr().(*net.TCPAddr).Port
	remotePort := peer.LocalAddr().(*net.TCPAddr).Port
	var found []int
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		local, err := syscall.Getsockname(fd)
		if err != nil {
			continue
		}
		remote, err := syscall.Getpeername(fd)
		if err != nil {
			continue
		}
		l, ok := local.(*syscall.SockaddrInet4)
		if !ok || l.Port != localPort {
			continue
		}
		r, ok := remote.(*syscall.SockaddrInet4)
		if ok && r.Port == remotePort {
			found = append(found, fd)
		}
	}
	return found
}

func TestEnginePollerFailureClosesLateConnection(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	s := e.shards[0]
	// Close on the owning loop, so the next real EpollWait fails without racing Wait
	s.enqueue(func() { _ = s.poller.Close() })
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("failed poller did not exit")
	}
	defer e.Close()
	stoppedAtExit := s.stopping.Load()
	handled := make(chan struct{})
	handler := e.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handler.ServeHTTP(w, r); close(handled) }))
	defer server.Close()
	peer, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = fmt.Fprintf(peer, "GET / HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n", server.Listener.Addr())
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(peer), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not finish")
	}
	s.taskMu.Lock()
	queued := len(s.tasks)
	s.taskMu.Unlock()
	before := serverSocketFDsForPeer(t, peer)
	defer func() {
		for _, fd := range serverSocketFDsForPeer(t, peer) {
			_ = syscall.Close(fd)
		}
	}()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	after := serverSocketFDsForPeer(t, peer)
	defer response.Body.Close()
	if len(before) != 0 || e.Count() != 0 {
		t.Errorf("late connection remained live: fds=%v count=%d", before, e.Count())
	}
	if len(after) != 0 || queued != 0 || !stoppedAtExit {
		t.Fatalf("failed shard retained late admission: stopping=%t queued=%d orphan_fds_after_engine_close=%v", stoppedAtExit, queued, after)
	}
}
