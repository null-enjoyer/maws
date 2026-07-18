package pool

import (
	"sync"
	"testing"
)

func resetBigPool() {
	bigMu.Lock()
	for i := range bigBuckets {
		bigBuckets[i] = bigBucket{}
	}
	bigRetained = 0
	bigMu.Unlock()
}

func TestGetBigCapacityIsClass(t *testing.T) {
	resetBigPool()
	cases := []struct {
		n       int
		wantCap int
	}{
		{MinBig, 1 << bigMinBits},                      // MaxMid+1 rounds up to the smallest big class
		{1 << bigMinBits, 1 << bigMinBits},             // exactly the smallest class
		{(1 << bigMinBits) + 1, 1 << (bigMinBits + 1)}, // one over rounds up
		{3 << 20, 4 << 20},
		{MaxBig, MaxBig},
		{MinBig - 1, MinBig - 1}, // MaxMid is below the big tier, allocated exactly
		{MaxBig + 1, MaxBig + 1},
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

func TestPutGetReuse(t *testing.T) {
	resetBigPool()
	const cap0 = 1 << bigMinBits // smallest big class
	b := make([]byte, cap0)
	b[0] = 0xAB
	p := &b
	PutBig(p)
	if bigRetained != int64(cap0) {
		t.Fatalf("after PutBig: retained=%d, want %d", bigRetained, cap0)
	}
	got := GetBig(MinBig) // MinBig rounds up to the smallest class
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

func TestPutBigDropsNonClass(t *testing.T) {
	resetBigPool()
	for _, capN := range []int{MinBig - 1, MinBig + 1, 3 << 20, MaxBig + 1, MaxBig << 1} {
		b := make([]byte, capN)
		PutBig(&b)
	}
	if bigRetained != 0 {
		t.Errorf("non-class buffers were retained: retained=%d, want 0", bigRetained)
	}
	PutBig(nil)
}

func TestPerClassCap(t *testing.T) {
	resetBigPool()
	const cap0 = 1 << bigMinBits
	for i := 0; i < bigPerClass+3; i++ {
		b := make([]byte, cap0)
		PutBig(&b)
	}
	if want := int64(bigPerClass) * int64(cap0); bigRetained != want {
		t.Errorf("per-class cap not enforced: retained=%d, want %d", bigRetained, want)
	}
}

func TestBudgetCap(t *testing.T) {
	resetBigPool()
	for bits := bigMaxBits; bits >= bigMinBits; bits-- {
		size := 1 << bits
		for i := 0; i < bigPerClass; i++ {
			b := make([]byte, size)
			PutBig(&b)
			if bigRetained > bigBudget {
				t.Fatalf("retained %d exceeded budget %d (class 1<<%d)", bigRetained, bigBudget, bits)
			}
		}
	}
	if bigRetained > bigBudget {
		t.Errorf("final retained=%d exceeds budget=%d", bigRetained, bigBudget)
	}
	resetBigPool()
}

func TestTierBoundaryUnambiguous(t *testing.T) {
	resetMidPool()
	resetBigPool()

	// A 2 MiB buffer (cap == MaxMid) must belong to exactly one tier: accepted
	// by the mid tier, rejected by the big tier.
	const boundary = MaxMid
	b := make([]byte, boundary)
	p := &b
	PutBig(p)
	if bigRetained != 0 {
		t.Fatalf("big tier accepted a boundary (%d) buffer: retained=%d, want 0", boundary, bigRetained)
	}
	PutMid(p)
	if midRetained != int64(boundary) {
		t.Fatalf("mid tier rejected a boundary (%d) buffer: retained=%d, want %d", boundary, midRetained, boundary)
	}

	// The class capacities of the two tiers are disjoint.
	if _, _, ok := bigClass(boundary); ok {
		t.Errorf("bigClass(%d) routed a mid-owned size into the big tier", boundary)
	}
	if _, _, ok := midClass(1 << bigMinBits); ok {
		t.Errorf("midClass(%d) routed a big-owned size into the mid tier", 1<<bigMinBits)
	}

	resetMidPool()
	resetBigPool()
}

func TestBigPoolConcurrent(t *testing.T) {
	resetBigPool()
	const goroutines, iters = 16, 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			n := MinBig << (g % 3)
			for i := 0; i < iters; i++ {
				p := GetBig(n)
				if cap(*p) < n {
					t.Errorf("GetBig(%d) returned cap %d < n", n, cap(*p))
					return
				}
				(*p)[0] = byte(g)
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
