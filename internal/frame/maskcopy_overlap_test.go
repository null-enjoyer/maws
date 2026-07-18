//go:build race

package frame_test

import (
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// TestMaskCopyOverlapPanicsUnderRace asserts the race build enforces MaskCopy's
// disjoint-buffer precondition by panicking on an overlapping dst/src
func TestMaskCopyOverlapPanicsUnderRace(t *testing.T) {
	key := [4]byte{1, 2, 3, 4}
	buf := make([]byte, 64)

	cases := []struct {
		name     string
		dst, src []byte
	}{
		{"identical", buf, buf},
		{"dst-inside-src", buf[8:24], buf},
		{"src-inside-dst", buf, buf[8:24]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("MaskCopy on overlapping buffers did not panic under the race build")
				}
			}()
			frame.MaskCopy(key, 0, tc.dst, tc.src)
		})
	}
}

// TestMaskCopyDisjointOK confirms the overlap guard does not fire for genuinely
// disjoint buffers
func TestMaskCopyDisjointOK(t *testing.T) {
	key := [4]byte{1, 2, 3, 4}
	src := make([]byte, 64)
	dst := make([]byte, 64)
	for i := range src {
		src[i] = byte(i)
	}
	frame.MaskCopy(key, 0, dst, src)
	for i := range src {
		if dst[i] != src[i]^key[i&3] {
			t.Fatalf("dst[%d] = %#x, want %#x", i, dst[i], src[i]^key[i&3])
		}
	}
}
