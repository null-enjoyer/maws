//go:build linux

package epoll

import (
	"net"
	"syscall"
	"testing"
	"time"
)

// socketPair returns a connected pair of non-blocking AF_UNIX stream fds and
// registers cleanup. Non-blocking mirrors how the Engine drives real sockets
// (level-triggered read-until-EAGAIN) and keeps test reads from ever blocking.
func socketPair(t *testing.T) (a, b int) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	for _, fd := range fds {
		if err := syscall.SetNonblock(fd, true); err != nil {
			t.Fatalf("set nonblock: %v", err)
		}
	}
	t.Cleanup(func() {
		syscall.Close(fds[0])
		syscall.Close(fds[1])
	})
	return fds[0], fds[1]
}

// waitReady loops Wait until at least one real event arrives or the deadline
// passes, absorbing EINTR-driven (0, nil) returns. Returns the count from the
// call that produced events (0 on timeout).
func waitReady(t *testing.T, p *Poller, into []Ready, timeoutMs int) int {
	t.Helper()
	deadline := time.Now().Add(time.Duration(timeoutMs) * time.Millisecond)
	for {
		n, err := p.Wait(into, timeoutMs)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if n > 0 {
			return n
		}
		if !time.Now().Before(deadline) {
			return 0
		}
	}
}

func newPoller(t *testing.T) *Poller {
	t.Helper()
	p, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return p
}

// TestAddReadable: registering one end Readable and writing the other end makes
// Wait report that fd Readable; the byte is then readable off the fd.
func TestAddReadable(t *testing.T) {
	p := newPoller(t)
	a, b := socketPair(t)

	if err := p.Add(a, Readable); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if _, err := syscall.Write(b, []byte("ping")); err != nil {
		t.Fatalf("write peer: %v", err)
	}

	into := make([]Ready, 8)
	n := waitReady(t, p, into, 1000)
	if n != 1 {
		t.Fatalf("Wait returned %d ready, want 1", n)
	}
	if into[0].FD != a {
		t.Fatalf("ready fd = %d, want %d", into[0].FD, a)
	}
	if into[0].Events&Readable == 0 {
		t.Fatalf("events = %b, want Readable set", into[0].Events)
	}

	buf := make([]byte, 16)
	m, err := syscall.Read(a, buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := string(buf[:m]); got != "ping" {
		t.Fatalf("read %q, want %q", got, "ping")
	}
}

// TestWake: a Wait that would otherwise block for a long time returns promptly
// once another goroutine calls Wake, and reports zero real events (the
// self-pipe is drained and never surfaced).
func TestWake(t *testing.T) {
	p := newPoller(t)

	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		into := make([]Ready, 8)
		n, err := p.Wait(into, 10_000) // would block up to 10s without a wake
		done <- result{n, err}
	}()

	// Give the loop goroutine time to enter EpollWait, then wake it.
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	if err := p.Wake(); err != nil {
		t.Fatalf("Wake: %v", err)
	}

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Wait: %v", r.err)
		}
		if r.n != 0 {
			t.Fatalf("Wait returned %d real events after Wake, want 0", r.n)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("Wait took %v to return after Wake, want prompt", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return within 2s after Wake")
	}
}

// TestMod: a fd added Readable-only is not reported writable; after Mod arms
// Writable, Wait reports it Writable (a fresh socketpair end has buffer space).
func TestMod(t *testing.T) {
	p := newPoller(t)
	a, _ := socketPair(t)

	if err := p.Add(a, Readable); err != nil {
		t.Fatalf("Add: %v", err)
	}
	// Nothing has been written to a, so with Readable-only interest there is
	// no event; confirm Wait times out empty.
	into := make([]Ready, 8)
	if n, err := p.Wait(into, 100); err != nil || n != 0 {
		t.Fatalf("pre-Mod Wait = (%d, %v), want (0, nil)", n, err)
	}

	if err := p.Mod(a, Readable|Writable); err != nil {
		t.Fatalf("Mod: %v", err)
	}
	n := waitReady(t, p, into, 1000)
	if n != 1 {
		t.Fatalf("Wait returned %d ready, want 1", n)
	}
	if into[0].FD != a {
		t.Fatalf("ready fd = %d, want %d", into[0].FD, a)
	}
	if into[0].Events&Writable == 0 {
		t.Fatalf("events = %b, want Writable set", into[0].Events)
	}
}

// TestDel: after Del, data on the peer must NOT surface as a readiness event.
func TestDel(t *testing.T) {
	p := newPoller(t)
	a, b := socketPair(t)

	if err := p.Add(a, Readable); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := p.Del(a); err != nil {
		t.Fatalf("Del: %v", err)
	}
	if _, err := syscall.Write(b, []byte("data")); err != nil {
		t.Fatalf("write peer: %v", err)
	}

	into := make([]Ready, 8)
	n, err := p.Wait(into, 200)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if n != 0 {
		t.Fatalf("Wait returned %d ready after Del (fd %d), want 0", n, into[0].FD)
	}
}

// TestDupConnFD: dup a real accepted loopback TCP conn, close the ORIGINAL
// net.Conn (the OFD survives via the dup's refcount), then drive reads off the
// dup through epoll and confirm the bytes the dialer wrote arrive.
func TestDupConnFD(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type accepted struct {
		c   net.Conn
		err error
	}
	accCh := make(chan accepted, 1)
	go func() {
		c, err := ln.Accept()
		accCh <- accepted{c, err}
	}()

	dialer, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer dialer.Close()

	acc := <-accCh
	if acc.err != nil {
		t.Fatalf("accept: %v", acc.err)
	}
	srv := acc.c

	fd, err := DupConnFD(srv)
	if err != nil {
		t.Fatalf("DupConnFD: %v", err)
	}
	defer syscall.Close(fd)
	// Close the ORIGINAL conn; the dup keeps the open file description alive.
	if err := srv.Close(); err != nil {
		t.Fatalf("close original conn: %v", err)
	}

	p := newPoller(t)
	if err := p.Add(fd, Readable); err != nil {
		t.Fatalf("Add dup: %v", err)
	}

	if _, err := dialer.Write([]byte("payload")); err != nil {
		t.Fatalf("dialer write: %v", err)
	}

	into := make([]Ready, 8)
	n := waitReady(t, p, into, 2000)
	if n != 1 {
		t.Fatalf("Wait returned %d ready, want 1", n)
	}
	if into[0].FD != fd {
		t.Fatalf("ready fd = %d, want %d", into[0].FD, fd)
	}
	if into[0].Events&Readable == 0 {
		t.Fatalf("events = %b, want Readable set", into[0].Events)
	}

	buf := make([]byte, 64)
	m, err := syscall.Read(fd, buf)
	if err != nil {
		t.Fatalf("read dup: %v", err)
	}
	if got := string(buf[:m]); got != "payload" {
		t.Fatalf("read %q, want %q", got, "payload")
	}
}

// TestWaitNoAllocs: with a pre-sized into slice and after a warmup that grows
// the internal events buffer, Wait must not allocate per call.
func TestWaitNoAllocs(t *testing.T) {
	p := newPoller(t)
	into := make([]Ready, 16)

	// Warmup: sizes the internal []syscall.EpollEvent buffer. timeoutMs 0 polls
	// and returns immediately (only the self-pipe is registered, not ready).
	if _, err := p.Wait(into, 0); err != nil {
		t.Fatalf("warmup Wait: %v", err)
	}

	allocs := testing.AllocsPerRun(100, func() {
		if _, err := p.Wait(into, 0); err != nil {
			t.Fatalf("Wait: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Wait allocated %v objects per call, want 0", allocs)
	}
}
