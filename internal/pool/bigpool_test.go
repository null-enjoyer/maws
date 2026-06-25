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
		{MinBig, MinBig},
		{MinBig + 1, MinBig << 1},
		{3 << 20, 4 << 20},
		{MaxBig, MaxBig},
		{MinBig - 1, MinBig - 1},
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
	b := make([]byte, MinBig, MinBig)
	b[0] = 0xAB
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

func TestPutBigDropsNonClass(t *testing.T) {
	resetBigPool()
	for _, capN := range []int{MinBig - 1, MinBig + 1, 3 << 20, MaxBig + 1, MaxBig << 1} {
		b := make([]byte, capN, capN)
		PutBig(&b)
	}
	if bigRetained != 0 {
		t.Errorf("non-class buffers were retained: retained=%d, want 0", bigRetained)
	}
	PutBig(nil)
}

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

func TestBudgetCap(t *testing.T) {
	resetBigPool()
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
