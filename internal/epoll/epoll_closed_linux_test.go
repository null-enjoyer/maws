//go:build linux

package epoll

import (
	"sync"
	"testing"
)

// TestClosedPollerGuards: once Close has run, Add/Mod/Del report errPollerClosed,
// Wake is a silent no-op, and Close itself is idempotent
func TestClosedPollerGuards(t *testing.T) {
	p, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := p.Add(3, Readable); err != errPollerClosed {
		t.Fatalf("Add after Close = %v, want errPollerClosed", err)
	}
	if err := p.Mod(3, Writable); err != errPollerClosed {
		t.Fatalf("Mod after Close = %v, want errPollerClosed", err)
	}
	if err := p.Del(3); err != errPollerClosed {
		t.Fatalf("Del after Close = %v, want errPollerClosed", err)
	}
	if err := p.Wake(); err != nil {
		t.Fatalf("Wake after Close = %v, want nil (no-op)", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil (idempotent)", err)
	}
}

// TestPollerModWakeVsCloseRace stresses off-loop Mod/Wake against a concurrent
// Close, mirroring engine callers (armEpolloutLocked -> Mod and ec.Close ->
// Wake) racing a shutting-down poller. It must not fault or touch a closed fd;
// run under -race for the assertion to bite
func TestPollerModWakeVsCloseRace(t *testing.T) {
	const iters = 200
	for i := 0; i < iters; i++ {
		p, err := New()
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		a, b := socketPair(t)
		_ = b
		if err := p.Add(a, Readable); err != nil {
			t.Fatalf("Add: %v", err)
		}

		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = p.Mod(a, Readable|Writable)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = p.Wake()
			}
		}()
		go func() {
			defer wg.Done()
			_ = p.Close()
		}()
		wg.Wait()
		_ = p.Close()
	}
}
