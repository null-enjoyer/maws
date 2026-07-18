package proto

import (
	"math"
	"testing"
)

// satReadLimit must saturate an int64 read limit at the platform int max rather
// than truncate. On a 32-bit build int(limit) wraps a limit above the int max to
// a negative (3<<30) or zero (4<<30) value, which reads as "unlimited" to the > 0
// guards and disables the decompressed-size ceiling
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

	// Multi-GiB limits exceed the int max on a 32-bit build; saturation must keep
	// the cap positive so the ceiling stays enabled and a bomb is still caught
	for _, limit := range []int64{3 << 30, 4 << 30, 1 << 40, math.MaxInt64} {
		got := satReadLimit(limit)
		if got <= 0 {
			t.Errorf("satReadLimit(%d) = %d, want a positive cap (ceiling would be disabled)", limit, got)
		}
		// Only meaningful where int is 32-bit: the limit is above the int max and
		// must clamp to it rather than wrap
		if int64(math.MaxInt) < limit && got != math.MaxInt {
			t.Errorf("satReadLimit(%d) = %d, want saturation to %d", limit, got, math.MaxInt)
		}
	}
}

// decompressCap routes through satReadLimit, so a huge read limit yields a
// positive cap that keeps the decompressed-size ceiling engaged
func TestDecompressCapSaturates(t *testing.T) {
	p := NewParser(Config{IsServer: true, ReadLimit: 3 << 30})
	if got := p.decompressCap(); got <= 0 || got != satReadLimit(3<<30) {
		t.Fatalf("decompressCap() = %d, want positive and equal to satReadLimit", got)
	}
	p = NewParser(Config{IsServer: true, ReadLimit: 0})
	if got := p.decompressCap(); got != 0 {
		t.Fatalf("decompressCap() = %d, want 0 (unlimited)", got)
	}
}
