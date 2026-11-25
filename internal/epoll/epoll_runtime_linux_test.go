//go:build linux

package epoll

import (
	"errors"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type pollWaitResult struct {
	n     int
	ready Ready
	err   error
}

func waitForPollerWake(p *Poller, timeout int, done chan<- pollWaitResult) {
	ready := make([]Ready, 1)
	n, err := p.Wait(ready, timeout)
	done <- pollWaitResult{n, ready[0], err}
}
func startPollerWait(t *testing.T, p *Poller, timeout int, done chan<- pollWaitResult) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		waitForPollerWake(p, timeout, done)
	}()
	t.Cleanup(func() {
		_ = p.Wake()
		<-stopped
	})
}

func awaitRuntimePark(t *testing.T, done <-chan pollWaitResult) {
	t.Helper()
	stacks := make([]byte, 64<<10)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		select {
		case r := <-done:
			t.Fatalf("wait returned before wake: %+v", r)
		default:
		}
		n := runtime.Stack(stacks, true)
		for _, stack := range strings.Split(string(stacks[:n]), "\n\n") {
			if strings.Contains(stack, "waitForPollerWake(") && strings.Contains(strings.SplitN(stack, "\n", 2)[0], "[IO wait]") {
				return
			}
		}
		runtime.Gosched()
	}
	t.Fatal("target waiter did not park in netpoll")
}
func TestRuntimeWaitDeadlinesAndWake(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)
	p := newPoller(t)
	a, b := socketPair(t)
	if err := p.Add(a, Readable); err != nil {
		t.Fatal(err)
	}
	ready := make([]Ready, 1)
	for i := 0; i < 12; i++ {
		if n, err := p.Wait(ready, 1); n != 0 || err != nil {
			t.Fatalf("expiration: %d %v", n, err)
		}
		if n, err := p.Wait(ready, 0); n != 0 || err != nil {
			t.Fatalf("nonblocking: %d %v", n, err)
		}
		done := make(chan pollWaitResult, 1)
		timeout := -1
		if i%2 == 0 {
			timeout = 1000
		}
		startPollerWait(t, p, timeout, done)
		awaitRuntimePark(t, done)
		if i%3 == 0 {
			if err := p.Wake(); err != nil {
				t.Fatal(err)
			}
		} else if _, err := syscall.Write(b, []byte{1}); err != nil {
			t.Fatal(err)
		}
		select {
		case r := <-done:
			expected := 1
			if i%3 == 0 {
				expected = 0
			}
			if r.err != nil || r.n != expected || (r.n == 1 && r.ready.FD != a) {
				t.Fatalf("wake result %+v", r)
			}
			if r.n == 1 {
				var buf [1]byte
				if n, err := syscall.Read(a, buf[:]); n != 1 || err != nil {
					t.Fatalf("read: %d %v", n, err)
				}
			}
		case <-time.After(time.Second):
			t.Fatal("wake lost")
		}
	}
}
func TestRuntimeWaitNoAllocs(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)
	p := newPoller(t)
	ready := make([]Ready, 1)
	allocs := testing.AllocsPerRun(20, func() {
		if n, err := p.Wait(ready, 1); n != 0 || err != nil {
			t.Fatalf("timed wait: %d %v", n, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("parked wait allocations: %v", allocs)
	}
}
func TestNativePollerLifetime(t *testing.T) {
	old := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(old)
	if n := nativePollers.Load(); n != 0 {
		t.Fatalf("initial native leases = %d", n)
	}
	pollers := make([]*Poller, 12)
	for i := range pollers {
		pollers[i] = newPoller(t)
		if pollers[i].native != (i < 3) {
			t.Fatalf("poller %d native = %v", i, pollers[i].native)
		}
	}
	if n := nativePollers.Load(); n != 3 {
		t.Fatalf("native leases = %d, want 3", n)
	}
	if err := pollers[0].Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pollers[3].Wait(make([]Ready, 1), 0); err != nil {
		t.Fatal(err)
	}
	if pollers[3].native {
		t.Fatal("runtime poller changed role after capacity returned")
	}
	replacement := newPoller(t)
	if !replacement.native || nativePollers.Load() != 3 {
		t.Fatal("released native lease was not available to a new poller")
	}
	for _, p := range append(pollers, replacement) {
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if n := nativePollers.Load(); n != 0 {
		t.Fatalf("native leases leaked after Close: %d", n)
	}
}

func awaitPollerWaitStates(t *testing.T, native, parked int) {
	t.Helper()
	stack := make([]byte, 256<<10)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		n := runtime.Stack(stack, true)
		gotNative, gotParked := 0, 0
		for _, s := range strings.Split(string(stack[:n]), "\n\n") {
			if !strings.Contains(s, "waitForPollerWake(") {
				continue
			}
			state := strings.SplitN(s, "\n", 2)[0]
			if strings.Contains(state, "[syscall]") {
				gotNative++
			}
			if strings.Contains(state, "[IO wait]") {
				gotParked++
			}
		}
		if gotNative == native && gotParked == parked {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("workers did not reach %d native and %d runtime waits", native, parked)
}

func TestPollersAllowFutureGoWake(t *testing.T) {
	for _, procs := range []int{1, 4} {
		t.Run(strconv.Itoa(procs), func(t *testing.T) {
			old := runtime.GOMAXPROCS(procs)
			defer runtime.GOMAXPROCS(old)
			pollers := make([]*Poller, 8)
			done := make(chan pollWaitResult, len(pollers))
			for i := range pollers {
				pollers[i] = newPoller(t)
				startPollerWait(t, pollers[i], -1, done)
			}
			awaitPollerWaitStates(t, procs-1, len(pollers)-(procs-1))
			time.AfterFunc(time.Millisecond, func() {
				for _, p := range pollers {
					_ = p.Wake()
				}
			})
			for range pollers {
				select {
				case r := <-done:
					if r.n != 0 || r.err != nil {
						t.Fatalf("future wake: %+v", r)
					}
				case <-time.After(time.Second):
					t.Fatal("future Go wake did not finish")
				}
			}
		})
	}
}

func TestNativePollersDowngradeAfterShrink(t *testing.T) {
	old := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(old)
	pollers := make([]*Poller, 3)
	done := make(chan pollWaitResult, len(pollers))
	for i := range pollers {
		pollers[i] = newPoller(t)
		if !pollers[i].native {
			t.Fatal("expected native poller before shrink")
		}
		startPollerWait(t, pollers[i], -1, done)
	}
	awaitPollerWaitStates(t, 3, 0)
	runtime.GOMAXPROCS(1)
	time.AfterFunc(time.Millisecond, func() {
		for _, p := range pollers {
			_ = p.Wake()
		}
	})
	for range pollers {
		select {
		case r := <-done:
			if r.n != 0 || r.err != nil {
				t.Fatalf("wake after shrink: %+v", r)
			}
		case <-time.After(time.Second):
			t.Fatal("future wake after in-flight shrink did not finish")
		}
	}
	for _, p := range pollers {
		if _, err := p.Wait(make([]Ready, 1), 0); err != nil {
			t.Fatal(err)
		}
		if p.native || p.file == nil {
			t.Fatal("poller did not release its excess native lease")
		}
	}
	if n := nativePollers.Load(); n != 0 {
		t.Fatalf("native leases after shrink = %d", n)
	}
}

func TestRuntimePollInitializationFailure(t *testing.T) {
	old := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(old)
	p := newPoller(t)
	if !p.native {
		t.Fatal("expected a native poller")
	}
	fd := p.epfd
	p.epfd = -1
	defer func() { p.epfd = fd }()
	runtime.GOMAXPROCS(1)
	ready := make([]Ready, 1)
	for range 2 {
		if _, err := p.Wait(ready, 0); !errors.Is(err, syscall.EBADF) {
			t.Fatalf("Wait after failed runtime initialization = %v, want EBADF", err)
		}
	}
	if p.native || nativePollers.Load() != 0 {
		t.Fatal("failed runtime initialization retained a native lease")
	}
}
