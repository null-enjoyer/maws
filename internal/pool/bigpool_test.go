package pool

import (
	"sync"
	"testing"
)

// resetBigPool clears the package-global big free-list so each test starts from a
// known empty state (the pool is process-global; tests would otherwise see each
// other's retained buffers). In-package test-only helper.
func resetBigPool() {
	bigMu.Lock()
	for i := range bigBuckets {
		bigBuckets[i] = bigBucket{}
	}
	bigRetained = 0
	bigMu.Unlock()
}

// TestGetBigCapacityIsClass pins that GetBig returns len==n and cap==the smallest
// power-of-two class >= n within [MinBig, MaxBig], and exactly n (unpooled) when
// out of range. The exact-class capacity is what lets PutBig recognize and recycle
// the buffer.
func TestGetBigCapacityIsClass(t *testing.T) {
	resetBigPool()
	cases := []struct {
		n       int
		wantCap int
	}{
		{MinBig, MinBig},          // exact low class
		{MinBig + 1, MinBig << 1}, // rounds up one class
		{3 << 20, 4 << 20},        // 3 MiB -> 4 MiB class
		{MaxBig, MaxBig},          // exact high class
		{MinBig - 1, MinBig - 1},  // below range: unpooled, cap==n
		{MaxBig + 1, MaxBig + 1},  // above range: unpooled, cap==n
	}
	for _, c := range cases {
		p := GetBig(c.n)
		if len(*p) != c.n {
			t.Errorf("GetBig(%d): len=%d, want %d", c.n, len(*p), c.n)
		}
		if cap(*p) != c.wantCap {
			t.Errorf("GetBig(%d): cap=%d, want %d", c.n, cap(*p), c.wantCap)
		}
	}
}

// TestPutGetReuse pins that a buffer returned by PutBig is handed back by the next
// GetBig of the same class (the reuse that eliminates re-zeroing), and that the
// retained-byte counter is symmetric across a Put/Get cycle.
func TestPutGetReuse(t *testing.T) {
	resetBigPool()
	b := make([]byte, MinBig, MinBig)
	b[0] = 0xAB // mark it
	p := &b
	PutBig(p)
	if bigRetained != int64(MinBig) {
		t.Fatalf("after PutBig: retained=%d, want %d", bigRetained, MinBig)
	}
	got := GetBig(MinBig)
	if &(*got)[0] != &b[0] {
		t.Errorf("GetBig did not return the pooled buffer (no reuse)")
	}
	if (*got)[0] != 0xAB {
		t.Errorf("reused buffer was zeroed; reuse must hand back bytes as-is")
	}
	if bigRetained != 0 {
		t.Errorf("after GetBig: retained=%d, want 0 (symmetric accounting)", bigRetained)
	}
}

// TestPutBigDropsNonClass pins that a buffer whose capacity is not an exact pooled
// class (or is out of range) is dropped, not cached — keeping the class buckets
// homogeneous so a later GetBig never has to reject or grow a mismatched buffer.
func TestPutBigDropsNonClass(t *testing.T) {
	resetBigPool()
	for _, capN := range []int{MinBig - 1, MinBig + 1, 3 << 20, MaxBig + 1, MaxBig << 1} {
		b := make([]byte, capN, capN)
		PutBig(&b)
	}
	if bigRetained != 0 {
		t.Errorf("non-class buffers were retained: retained=%d, want 0", bigRetained)
	}
	PutBig(nil) // must be a no-op, not a panic
}

// TestPerClassCap pins that a bucket retains at most bigPerClass buffers; excess
// puts of the same class are dropped.
func TestPerClassCap(t *testing.T) {
	resetBigPool()
	for i := 0; i < bigPerClass+3; i++ {
		b := make([]byte, MinBig, MinBig)
		PutBig(&b)
	}
	if want := int64(bigPerClass) * int64(MinBig); bigRetained != want {
		t.Errorf("per-class cap not enforced: retained=%d, want %d", bigRetained, want)
	}
}

// TestBudgetCap is the DoS-bound pin: no sequence of PutBigs can drive total
// retained memory above bigBudget. It cycles distinct large classes (whose
// per-class*count product far exceeds the budget) and asserts the global byte
// ceiling holds — this is the M3 invariant that keeps retained memory a fixed
// constant independent of connection count.
func TestBudgetCap(t *testing.T) {
	resetBigPool()
	// Walk classes high-to-low, putting bigPerClass of each, well past the budget.
	for bits := bigMaxBits; bits >= bigMinBits; bits-- {
		size := 1 << bits
		for i := 0; i < bigPerClass; i++ {
			b := make([]byte, size, size)
			PutBig(&b)
			if bigRetained > bigBudget {
				t.Fatalf("retained %d exceeded budget %d (class 1<<%d)", bigRetained, bigBudget, bits)
			}
		}
	}
	if bigRetained > bigBudget {
		t.Errorf("final retained=%d exceeds budget=%d", bigRetained, bigBudget)
	}
	resetBigPool() // release the buffers we pinned
}

// TestBigPoolConcurrent is the -race target: many goroutines hammer GetBig/PutBig
// concurrently (as separate shard loop goroutines would). It asserts no race, no
// panic, no negative or over-budget retained counter, and that every buffer
// handed out is at least the requested size.
func TestBigPoolConcurrent(t *testing.T) {
	resetBigPool()
	const goroutines, iters = 16, 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			// Vary the requested class by goroutine so multiple buckets see traffic.
			n := MinBig << (g % 3) // 2 / 4 / 8 MiB
			for i := 0; i < iters; i++ {
				p := GetBig(n)
				if cap(*p) < n {
					t.Errorf("GetBig(%d) returned cap %d < n", n, cap(*p))
					return
				}
				(*p)[0] = byte(g) // touch it (race detector watches the backing array)
				PutBig(p)
			}
		}(g)
	}
	wg.Wait()
	if bigRetained < 0 || bigRetained > bigBudget {
		t.Errorf("retained out of bounds after concurrent churn: %d (budget %d)", bigRetained, bigBudget)
	}
	resetBigPool()
}
