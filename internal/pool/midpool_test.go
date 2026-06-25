package pool

import (
	"sync"
	"testing"
)

func resetMidPool() {
	midMu.Lock()
	for i := range midBuckets {
		midBuckets[i] = midBucket{}
	}
	midRetained = 0
	midMu.Unlock()
}

func TestGetMidCapacityIsClass(t *testing.T) {
	resetMidPool()
	cases := []struct {
		n       int
		wantCap int
	}{
		{MinMid, MinMid},
		{MinMid + 1, MinMid << 1},
		{192 << 10, 256 << 10},
		{MaxMid, MaxMid},
		{MinMid - 1, MinMid - 1},
		{MaxMid + 1, MaxMid + 1},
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

func TestPutGetMidReuse(t *testing.T) {
	resetMidPool()
	b := make([]byte, MinMid, MinMid)
	b[0] = 0xAB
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

func TestPutMidDropsNonClass(t *testing.T) {
	resetMidPool()
	for _, capN := range []int{MinMid - 1, MinMid + 1, 192 << 10, MaxMid + 1, MaxMid << 1} {
		b := make([]byte, capN, capN)
		PutMid(&b)
	}
	if midRetained != 0 {
		t.Errorf("non-class buffers were retained: retained=%d, want 0", midRetained)
	}
	PutMid(nil)
}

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

func TestMidBudgetIndependentOfN(t *testing.T) {
	resetMidPool()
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
	resetMidPool()
}

func TestMidPoolConcurrent(t *testing.T) {
	resetMidPool()
	const goroutines, iters = 16, 200
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			n := MinMid << (g % 3)
			for i := 0; i < iters; i++ {
				p := GetMid(n)
				if cap(*p) < n {
					t.Errorf("GetMid(%d) returned cap %d < n", n, cap(*p))
					return
				}
				(*p)[0] = byte(g)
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
