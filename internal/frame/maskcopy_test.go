package frame

import (
	"bytes"
	"testing"
)

// TestMaskCopyMatchesMask pins MaskCopy(dst, src) to copy(dst, src)+Mask(dst)
// across lengths (covering every unrolled block size and tail), source/dest
// offsets (alignment), and start positions.
func TestMaskCopyMatchesMask(t *testing.T) {
	const maxLen, maxOff = 200, 7
	src := make([]byte, maxOff+maxLen)
	got := make([]byte, maxOff+maxLen)
	want := make([]byte, maxOff+maxLen)
	seed := 0
	for ki, key := range maskTestKeys {
		for length := 0; length <= maxLen; length++ {
			for off := 0; off <= maxOff; off++ {
				for pos := 0; pos <= 3; pos++ {
					seed++
					maskFill(src, seed)
					maskFill(got, seed+1)
					copy(want, got)
					gotPos := MaskCopy(key, pos, got[off:off+length], src[off:off+length])
					copy(want[off:off+length], src[off:off+length])
					wantPos := Mask(key, pos, want[off:off+length])
					if gotPos != wantPos {
						t.Fatalf("key#%d len=%d off=%d pos=%d: returned pos %d, want %d",
							ki, length, off, pos, gotPos, wantPos)
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("key#%d len=%d off=%d pos=%d:\n got %x\nwant %x",
							ki, length, off, pos, got, want)
					}
				}
			}
		}
	}
}

// TestMaskCopyContinuation verifies the returned position chains split
// MaskCopy calls identically to masking the whole payload at once.
func TestMaskCopyContinuation(t *testing.T) {
	const n = 67
	src := make([]byte, n)
	maskFill(src, 54321)
	for ki, key := range maskTestKeys {
		for pos0 := 0; pos0 <= 3; pos0++ {
			whole := make([]byte, n)
			wholePos := MaskCopy(key, pos0, whole, src)
			for split := 0; split <= n; split++ {
				b := make([]byte, n)
				p := MaskCopy(key, pos0, b[:split], src[:split])
				p = MaskCopy(key, p, b[split:], src[split:])
				if !bytes.Equal(b, whole) {
					t.Fatalf("key#%d pos0=%d split=%d: split != whole\n got %x\nwant %x",
						ki, pos0, split, b, whole)
				}
				if p != wholePos {
					t.Fatalf("key#%d pos0=%d split=%d: final pos %d, want %d",
						ki, pos0, split, p, wholePos)
				}
			}
		}
	}
}

// TestMaskCopyLongerDst verifies bytes of dst beyond len(src) are untouched.
func TestMaskCopyLongerDst(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	src := make([]byte, 21)
	maskFill(src, 3)
	dst := make([]byte, 40)
	maskFill(dst, 9)
	tail := bytes.Clone(dst[len(src):])
	MaskCopy(key, 0, dst, src)
	if !bytes.Equal(dst[len(src):], tail) {
		t.Errorf("MaskCopy wrote past len(src): got %x, want %x", dst[len(src):], tail)
	}
}

func TestMaskCopyZeroAllocs(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for _, size := range []int{0, 7, 13, 125, 64 * 1024} {
		src := make([]byte, size)
		dst := make([]byte, size)
		pos := 0
		if n := testing.AllocsPerRun(100, func() {
			pos = MaskCopy(key, pos, dst, src)
		}); n != 0 {
			t.Errorf("size=%d: MaskCopy allocates %v per run, want 0", size, n)
		}
	}
}

// BenchmarkMaskCopy measures the fused pass; BenchmarkCopyThenMask is the
// two-pass sequence it replaces, for comparison.
func BenchmarkMaskCopy(b *testing.B) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for _, bc := range []struct {
		name string
		size int
	}{
		{"125B", 125},
		{"1KB", 1024},
		{"4KB", 4 * 1024},
		{"64KB", 64 * 1024},
	} {
		b.Run(bc.name, func(b *testing.B) {
			src := make([]byte, bc.size)
			dst := make([]byte, bc.size)
			maskFill(src, bc.size)
			b.SetBytes(int64(bc.size))
			b.ReportAllocs()
			pos := 0
			for b.Loop() {
				pos = MaskCopy(key, pos, dst, src)
			}
			if pos < 0 || pos > 3 {
				b.Fatalf("impossible pos %d", pos)
			}
		})
	}
}

func BenchmarkCopyThenMask(b *testing.B) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for _, bc := range []struct {
		name string
		size int
	}{
		{"125B", 125},
		{"1KB", 1024},
		{"4KB", 4 * 1024},
		{"64KB", 64 * 1024},
	} {
		b.Run(bc.name, func(b *testing.B) {
			src := make([]byte, bc.size)
			dst := make([]byte, bc.size)
			maskFill(src, bc.size)
			b.SetBytes(int64(bc.size))
			b.ReportAllocs()
			pos := 0
			for b.Loop() {
				copy(dst, src)
				pos = Mask(key, pos, dst)
			}
			if pos < 0 || pos > 3 {
				b.Fatalf("impossible pos %d", pos)
			}
		})
	}
}
