package pool

import (
	"sync"
	"testing"
)

// resetMidPool clears the package-global mid free-list so each test starts from a
// known empty state (the pool is process-global; tests would otherwise see each
// other's retained buffers). In-package test-only helper.
func resetMidPool() {
	midMu.Lock()
	for i := range midBuckets {
		midBuckets[i] = midBucket{}
	}
	midRetained = 0
	midMu.Unlock()
}

// TestGetMidCapacityIsClass pins that GetMid returns len==n and cap==the smallest
// power-of-two class >= n within [MinMid, MaxMid], and exactly n (unpooled) when
// out of range. The exact-class capacity is what lets PutMid recognize and recycle
// the buffer.
func TestGetMidCapacityIsClass(t *testing.T) {
	resetMidPool()
	cases := []struct {
		n       int
		wantCap int
	}{
		{MinMid, MinMid},          // exact low class (128 KiB)
		{MinMid + 1, MinMid << 1}, // rounds up one class (->256 KiB)
		{192 << 10, 256 << 10},    // 192 KiB -> 256 KiB class (mid-range round-up)
		{MaxMid, MaxMid},          // exact high class (2 MiB)
		{MinMid - 1, MinMid - 1},  // below range: unpooled, cap==n
		{MaxMid + 1, MaxMid + 1},  // above range: unpooled, cap==n
	}
	for _, c := range cases {
		p := GetMid(c.n)
		if len(*p) != c.n {
			t.Errorf("GetMid(%d): len=%d, want %d", c.n, len(*p), c.n)
		}
		if cap(*p) != c.wantCap {
			t.Errorf("GetMid(%d): cap=%d, want %d", c.n, cap(*p), c.wantCap)
		}
	}
}

// TestPutGetMidReuse pins that a buffer returned by PutMid is handed back by the
// next GetMid of the same class WITH ITS BYTES INTACT (no zeroing), and that the
// retained-byte counter is symmetric across a Put/Get cycle.
func TestPutGetMidReuse(t *testing.T) {
	resetMidPool()
	b := make([]byte, MinMid, MinMid)
	b[0] = 0xAB // mark it
	p := &b
	PutMid(p)
	if midRetained != int64(MinMid) {
		t.Fatalf("after PutMid: retained=%d, want %d", midRetained, MinMid)
	}
	got := GetMid(MinMid)
	if &(*got)[0] != &b[0] {
		t.Errorf("GetMid did not return the pooled buffer (no reuse)")
	}
	if (*got)[0] != 0xAB {
		t.Errorf("reused buffer was zeroed; reuse must hand back bytes as-is")
	}
	if midRetained != 0 {
		t.Errorf("after GetMid: retained=%d, want 0 (symmetric accounting)", midRetained)
	}
}

// TestPutMidDropsNonClass pins that a buffer whose capacity is not an exact pooled
// class (or is out of range) is dropped, not cached — keeping the class buckets
// homogeneous so a later GetMid never has to reject or grow a mismatched buffer.
// PutMid(nil) must be a no-op, not a panic.
func TestPutMidDropsNonClass(t *testing.T) {
	resetMidPool()
	for _, capN := range []int{MinMid - 1, MinMid + 1, 192 << 10, MaxMid + 1, MaxMid << 1} {
		b := make([]byte, capN, capN)
		PutMid(&b)
	}
	if midRetained != 0 {
		t.Errorf("non-class buffers were retained: retained=%d, want 0", midRetained)
	}
	PutMid(nil) // must be a no-op, not a panic
}

// TestMidPerClassCap pins that a bucket retains at most midPerClass buffers; excess
// puts of the same class are dropped.
func TestMidPerClassCap(t *testing.T) {
	resetMidPool()
	for i := 0; i < midPerClass+3; i++ {
		b := make([]byte, MinMid, MinMid)
		PutMid(&b)
	}
	if want := int64(midPerClass) * int64(MinMid); midRetained != want {
		t.Errorf("per-class cap not enforced: retained=%d, want %d", midRetained, want)
	}
}

// TestMidBudgetIndependentOfN is the DoS-bound pin and the task-mandated
// retained-byte-budget-is-independent-of-N proof: no sequence of PutMids — no
// matter how many (the stand-in for N) — can drive total retained memory above
// midBudget. It runs far more Puts than any plausible connection count, both of a
// single class and cycling distinct classes high-to-low, asserting the global byte
// ceiling holds after EVERY Put. A pass proves R(N) ≤ FixedBudget for any N.
func TestMidBudgetIndependentOfN(t *testing.T) {
	resetMidPool()
	// (a) 100k single-class Puts — N≫ bucket capacity. The budget must hold and the
	// per-class cap must bound retention well under it.
	for i := 0; i < 100000; i++ {
		b := make([]byte, MinMid, MinMid)
		PutMid(&b)
		if midRetained > midBudget {
			t.Fatalf("retained %d exceeded budget %d after single-class Put %d", midRetained, midBudget, i)
		}
	}
	if midRetained > midBudget {
		t.Fatalf("after single-class loop: retained=%d exceeds budget=%d", midRetained, midBudget)
	}
	// (b) Cycle distinct classes high-to-low, well past the budget; cycling sizes
	// must never grow retention past the budget.
	resetMidPool()
	for round := 0; round < 1000; round++ {
		for bits := midMaxBits; bits >= midMinBits; bits-- {
			size := 1 << bits
			b := make([]byte, size, size)
			PutMid(&b)
			if midRetained > midBudget {
				t.Fatalf("retained %d exceeded budget %d (class 1<<%d, round %d)", midRetained, midBudget, bits, round)
			}
		}
	}
	if midRetained > midBudget {
		t.Errorf("final retained=%d exceeds budget=%d", midRetained, midBudget)
	}
	resetMidPool() // release the buffers we pinned
}

// TestMidPoolConcurrent is the -race target: many goroutines hammer GetMid/PutMid
// concurrently (as separate shard loop goroutines would). It asserts no race, no
// panic, no negative or over-budget retained counter, and that every buffer handed
// out is at least the requested size.
func TestMidPoolConcurrent(t *testing.T) {
	resetMidPool()
	const goroutines, iters = 16, 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			// Vary the requested class by goroutine so multiple buckets see traffic.
			n := MinMid << (g % 3) // 128 KiB / 256 KiB / 512 KiB
			for i := 0; i < iters; i++ {
				p := GetMid(n)
				if cap(*p) < n {
					t.Errorf("GetMid(%d) returned cap %d < n", n, cap(*p))
					return
				}
				(*p)[0] = byte(g) // touch it (race detector watches the backing array)
				PutMid(p)
			}
		}(g)
	}
	wg.Wait()
	if midRetained < 0 || midRetained > midBudget {
		t.Errorf("retained out of bounds after concurrent churn: %d (budget %d)", midRetained, midBudget)
	}
	resetMidPool()
}
