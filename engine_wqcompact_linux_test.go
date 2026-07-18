//go:build linux

package maws

import (
	"syscall"
	"testing"

	"github.com/null-enjoyer/maws/internal/epoll"
)

// TestEngineWriteQueueCompactsUnderBackpressure guards the outbound-queue memory
// bound. Under sustained backpressure the queue drains only partially on each
// writable event (EAGAIN before woff reaches len(wq)), so the already-sent prefix
// must be reclaimed. Without compaction on the partial-drain path the backing
// array grows with every byte ever sent while WriteQueueLimit, which measures
// only the unsent bytes, never fires.
func TestEngineWriteQueueCompactsUnderBackpressure(t *testing.T) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatalf("socketpair: %v", err)
	}
	w, r := fds[0], fds[1]
	defer syscall.Close(w)
	defer syscall.Close(r)
	// Small, fixed socket buffers so writes block quickly and the backlog stays a
	// small constant independent of the kernel's autotuning.
	_ = syscall.SetsockoptInt(w, syscall.SOL_SOCKET, syscall.SO_SNDBUF, 8192)
	_ = syscall.SetsockoptInt(r, syscall.SOL_SOCKET, syscall.SO_RCVBUF, 8192)
	if err := syscall.SetNonblock(w, true); err != nil {
		t.Fatalf("set w nonblock: %v", err)
	}
	if err := syscall.SetNonblock(r, true); err != nil {
		t.Fatalf("set r nonblock: %v", err)
	}

	poller, err := epoll.New()
	if err != nil {
		t.Fatalf("epoll.New: %v", err)
	}
	defer poller.Close()
	if err := poller.Add(w, epoll.Readable); err != nil {
		t.Fatalf("poller.Add: %v", err)
	}

	const wqLimit = 1 << 20 // 1 MiB
	s := &shard{e: &Engine{wqLimit: wqLimit}, poller: poller}
	ec := &engineConn{fd: w, shard: s}

	chunk := make([]byte, 4096)
	drain := make([]byte, 4096)

	// Prime: fill the kernel send buffer and leave a persistent unsent backlog.
	for i := 0; i < 8; i++ {
		if _, err := ec.Write(chunk); err != nil {
			t.Fatalf("prime write %d: %v", i, err)
		}
	}

	// Steady state: each cycle frees one chunk of kernel space, appends one chunk,
	// and lets onWritable flush and compact. The unsent backlog stays roughly
	// constant; a leaking queue would grow the backing array one chunk per cycle.
	const cycles = 4096
	for i := 0; i < cycles; i++ {
		_, _ = syscall.Read(r, drain)
		if _, err := ec.Write(chunk); err != nil {
			t.Fatalf("cycle %d write: %v", i, err)
		}
		s.onWritable(ec)
	}

	ec.wmu.Lock()
	gotCap := cap(ec.wq)
	unsent := len(ec.wq) - ec.woff
	ec.wmu.Unlock()

	// ~16 MiB was pushed; a queue that never reclaims the sent prefix holds it
	// all. The bound is the unsent backlog (tens of KiB), far below wqLimit.
	if gotCap > 2*wqLimit {
		t.Fatalf("wq backing array cap=%d bytes grew unbounded (unsent=%d, wqLimit=%d): the sent prefix is not reclaimed on partial drain",
			gotCap, unsent, wqLimit)
	}
}
