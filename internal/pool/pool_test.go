package pool

import (
	"strconv"
	"testing"
	"unsafe"
)

func TestGetLengthAndCapacity(t *testing.T) {
	cases := []struct {
		n       int
		wantCap int
	}{
		{0, MinSize},
		{1, MinSize},
		{64, MinSize},
		{65, 128},
		{128, 128},
		{129, 256},
		{1000, 1024},
		{1024, 1024},
		{1 << 20, MaxSize},
		{1<<20 + 1, 1<<20 + 1}, // over MaxSize: exact, non-pooled
		{5 << 20, 5 << 20},
	}
	for _, c := range cases {
		p := Get(c.n)
		if got := len(*p); got != c.n {
			t.Errorf("Get(%d): len = %d, want %d", c.n, got, c.n)
		}
		if got := cap(*p); got != c.wantCap {
			t.Errorf("Get(%d): cap = %d, want %d", c.n, got, c.wantCap)
		}
	}
}

func TestClassIndexBoundaries(t *testing.T) {
	// Every exact class size and the size one above it must map correctly.
	for b := minBits; b <= maxBits; b++ {
		size := 1 << b
		idx, ok := classIndex(size)
		if !ok || idx != b-minBits {
			t.Errorf("classIndex(%d) = (%d,%v), want (%d,true)", size, idx, ok, b-minBits)
		}
		if b < maxBits {
			idx, ok := classIndex(size + 1)
			if !ok || idx != b-minBits+1 {
				t.Errorf("classIndex(%d) = (%d,%v), want (%d,true)", size+1, idx, ok, b-minBits+1)
			}
		}
	}
	if _, ok := classIndex(MaxSize + 1); ok {
		t.Errorf("classIndex(MaxSize+1) reported poolable, want not poolable")
	}
}

// TestRecycle proves a Put'd buffer is handed back by the next same-class Get:
// the backing array pointer must match. (sync.Pool can theoretically drop an
// entry across a GC, so we Put-then-Get immediately with no GC in between.)
func TestRecycle(t *testing.T) {
	if raceEnabled {
		// The race build makes sync.Pool drop Put'd entries, so the exact
		// backing-array reuse asserted below cannot hold; covered without -race.
		t.Skip("sync.Pool does not recycle deterministically under the race detector")
	}
	p1 := Get(1000) // class 1024
	data1 := unsafe.Pointer(&(*p1)[:1][0])
	Put(p1)
	p2 := Get(900) // same class 1024
	data2 := unsafe.Pointer(&(*p2)[:1][0])
	if data1 != data2 {
		t.Errorf("Put then Get did not recycle the same backing array")
	}
	if cap(*p2) != 1024 || len(*p2) != 900 {
		t.Errorf("recycled buffer has len=%d cap=%d, want len=900 cap=1024", len(*p2), cap(*p2))
	}
}

// TestPutDropsNonClass verifies that buffers whose cap is not a class size are
// silently dropped rather than poisoning a pool (which would make a later Get
// return a wrong-sized buffer).
func TestPutDropsNonClass(t *testing.T) {
	odd := make([]byte, 1000) // cap 1000, not a power of two
	Put(&odd)
	// A subsequent Get(1000) must still yield a 1024-cap buffer, not the 1000.
	p := Get(1000)
	if cap(*p) != 1024 {
		t.Errorf("Get after dropping odd buffer: cap = %d, want 1024", cap(*p))
	}

	over := make([]byte, MaxSize+1) // oversized, non-pooled
	Put(&over)                      // must not panic and must not be pooled

	Put(nil) // must not panic
}

func TestPutRestoresFullLength(t *testing.T) {
	p := Get(10) // class 64, len shortened to 10
	Put(p)
	if len(*p) != cap(*p) {
		t.Errorf("after Put, len=%d cap=%d; Put must restore full class length", len(*p), cap(*p))
	}
}

// TestGetPutZeroAlloc asserts the steady-state Get/Put round trip allocates
// nothing once the pool is warm — the core promise of the package.
func TestGetPutZeroAlloc(t *testing.T) {
	for _, n := range []int{32, 64, 200, 1024, 60000, 1 << 20} {
		Put(Get(n)) // warm
		if a := testing.AllocsPerRun(1000, func() {
			Put(Get(n))
		}); a != 0 {
			t.Errorf("n=%d: Get/Put round trip allocates %v/op, want 0", n, a)
		}
	}
}

func BenchmarkGetPut(b *testing.B) {
	for _, n := range []int{64, 1024, 16384} {
		b.Run(sizeName(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				Put(Get(n))
			}
		})
	}
}

func sizeName(n int) string {
	if n >= 1024 {
		return strconv.Itoa(n/1024) + "KB"
	}
	return strconv.Itoa(n) + "B"
}
