package maws

import (
	"math"
	"testing"
)

// TestSatReadLimitSaturates checks satReadLimit clamps an int64 limit at the platform int max, so a 32-bit int() wrap of an over-max limit cannot read as "unlimited" and disable the ceiling
func TestSatReadLimitSaturates(t *testing.T) {
	cases := []struct {
		name  string
		limit int64
		want  int
	}{
		{"unlimited-zero", 0, 0},
		{"unlimited-negative", -1, 0},
		{"small", 1024, 1024},
		{"int-max", math.MaxInt, math.MaxInt},
		{"int64-max", math.MaxInt64, math.MaxInt},
	}
	for _, tc := range cases {
		if got := satReadLimit(tc.limit); got != tc.want {
			t.Errorf("%s: satReadLimit(%d) = %d, want %d", tc.name, tc.limit, got, tc.want)
		}
	}

	// Multi-GiB limits exceed the int max on a 32-bit build - saturation keeps the cap positive so the ceiling stays enabled and a bomb is still caught
	for _, limit := range []int64{3 << 30, 4 << 30, 1 << 40, math.MaxInt64} {
		got := satReadLimit(limit)
		if got <= 0 {
			t.Errorf("satReadLimit(%d) = %d, want a positive cap (ceiling would be disabled)", limit, got)
		}
		// Only meaningful where int is 32-bit: the limit exceeds the int max and must clamp to it, not wrap
		if int64(math.MaxInt) < limit && got != math.MaxInt {
			t.Errorf("satReadLimit(%d) = %d, want saturation to %d", limit, got, math.MaxInt)
		}
	}
}

// TestDecompressCapSaturates checks decompressCap routes through satReadLimit, so a huge read limit yields a positive cap that keeps the ceiling engaged
func TestDecompressCapSaturates(t *testing.T) {
	c := &Conn{connRead: &connRead{}}
	c.readLimit.Store(3 << 30)
	if got := c.decompressCap(); got <= 0 || got != satReadLimit(3<<30) {
		t.Fatalf("decompressCap() = %d, want positive and equal to satReadLimit", got)
	}
	c.readLimit.Store(0)
	if got := c.decompressCap(); got != 0 {
		t.Fatalf("decompressCap() = %d, want 0 (unlimited)", got)
	}
}
