package frame

// Tests for the RFC 6455 §5.3 masking primitive. All symbols here are
// prefixed mask/Mask to stay disjoint from the header-codec tests.

import (
	"bytes"
	"testing"
)

// maskRef is the byte-at-a-time reference implementation of RFC 6455 §5.3:
// octet i of the payload is XORed with octet (pos+i) mod 4 of the key. It is
// the oracle Mask is verified against.
func maskRef(key [4]byte, pos int, b []byte) int {
	pos &= 3
	for i := range b {
		b[i] ^= key[pos]
		pos = (pos + 1) & 3
	}
	return pos
}

var maskTestKeys = [...][4]byte{
	{0x00, 0x00, 0x00, 0x00}, // degenerate: masking is the identity
	{0x01, 0x02, 0x03, 0x04},
	{0xff, 0x00, 0xaa, 0x55},
	{0x37, 0xfa, 0x21, 0x3d}, // RFC 6455 §5.7 example key
}

// maskFill deterministically fills b with case-dependent non-trivial data.
func maskFill(b []byte, seed int) {
	for i := range b {
		b[i] = byte(i*131 + seed*89 + 7)
	}
}

// TestMaskRFC6455Example verifies the worked single-frame masked text example
// from RFC 6455 §5.7: "Hello" masked with key 37 fa 21 3d yields
// 7f 9f 4d 51 58. This anchors Mask to the spec independently of maskRef.
func TestMaskRFC6455Example(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	b := []byte("Hello")
	pos := Mask(key, 0, b)
	want := []byte{0x7f, 0x9f, 0x4d, 0x51, 0x58}
	if !bytes.Equal(b, want) {
		t.Errorf("Mask(%x, 0, \"Hello\") = %x, want %x", key, b, want)
	}
	if pos != 1 { // 5 bytes consumed: (0+5)&3 == 1
		t.Errorf("returned pos = %d, want 1", pos)
	}
	// The transform is its own inverse: unmasking restores the plaintext.
	Mask(key, 0, b)
	if !bytes.Equal(b, []byte("Hello")) {
		t.Errorf("Mask twice = %q, want %q", b, "Hello")
	}
}

// TestMaskMatchesReference is the property test from the acceptance
// criteria: Mask equals the byte-wise reference for all lengths 0–70 ×
// all slice start offsets 0–7 within a larger backing array × all pos
// values 0–3, across several keys. Comparing the FULL backing arrays also
// proves Mask never writes outside the subslice it was given.
func TestMaskMatchesReference(t *testing.T) {
	const maxLen, maxOff = 70, 7
	got := make([]byte, maxOff+maxLen)
	want := make([]byte, maxOff+maxLen)
	seed := 0
	for ki, key := range maskTestKeys {
		for length := 0; length <= maxLen; length++ {
			for off := 0; off <= maxOff; off++ {
				for pos := 0; pos <= 3; pos++ {
					seed++
					maskFill(got, seed)
					copy(want, got)
					gotPos := Mask(key, pos, got[off:off+length])
					wantPos := maskRef(key, pos, want[off:off+length])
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

// TestMaskContinuation verifies split-read/write threading: masking a
// 67-byte buffer in two chunks at EVERY split position, threading the
// returned pos into the second call, equals masking it whole — for every
// starting pos.
func TestMaskContinuation(t *testing.T) {
	const n = 67
	orig := make([]byte, n)
	maskFill(orig, 12345)
	for ki, key := range maskTestKeys {
		for pos0 := 0; pos0 <= 3; pos0++ {
			whole := bytes.Clone(orig)
			wholePos := Mask(key, pos0, whole)
			for split := 0; split <= n; split++ {
				b := bytes.Clone(orig)
				p := Mask(key, pos0, b[:split])
				p = Mask(key, p, b[split:])
				if !bytes.Equal(b, whole) {
					t.Fatalf("key#%d pos0=%d split=%d: split-masked != whole-masked\n got %x\nwant %x",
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

// TestMaskPosNormalization verifies the documented contract that the key
// offset is taken as pos&3, so any prior returned offset — or any larger
// int — selects the same key phase as its low two bits.
func TestMaskPosNormalization(t *testing.T) {
	key := [4]byte{0x01, 0x02, 0x03, 0x04}
	for _, pos := range []int{4, 5, 7, 1003} {
		a := make([]byte, 23)
		b := make([]byte, 23)
		maskFill(a, pos)
		copy(b, a)
		gotPos := Mask(key, pos, a)
		wantPos := Mask(key, pos&3, b)
		if !bytes.Equal(a, b) || gotPos != wantPos {
			t.Errorf("pos=%d: Mask(pos) != Mask(pos&3): pos %d vs %d, bytes equal=%v",
				pos, gotPos, wantPos, bytes.Equal(a, b))
		}
		if gotPos < 0 || gotPos > 3 {
			t.Errorf("pos=%d: returned offset %d outside [0,3]", pos, gotPos)
		}
	}
}

// TestMaskZeroAllocs asserts the acceptance criterion that Mask performs
// zero heap allocations per call, on both the word path and the
// byte-wise-only (short buffer) path.
func TestMaskZeroAllocs(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for _, size := range []int{0, 7, 13, 125, 64 * 1024} {
		buf := make([]byte, size)
		pos := 0
		if n := testing.AllocsPerRun(100, func() {
			pos = Mask(key, pos, buf)
		}); n != 0 {
			t.Errorf("size=%d: Mask allocates %v per run, want 0", size, n)
		}
	}
}

func BenchmarkMask(b *testing.B) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for _, bc := range []struct {
		name string
		size int
	}{
		{"8B", 8},
		{"64B", 64},
		{"125B", 125},
		{"256B", 256},
		{"1KB", 1024},
		{"4KB", 4 * 1024},
		{"64KB", 64 * 1024},
	} {
		b.Run(bc.name, func(b *testing.B) {
			buf := make([]byte, bc.size)
			maskFill(buf, bc.size)
			b.SetBytes(int64(bc.size))
			b.ReportAllocs()
			pos := 0
			for b.Loop() {
				pos = Mask(key, pos, buf)
			}
			if pos < 0 || pos > 3 {
				b.Fatalf("impossible pos %d", pos)
			}
		})
	}
}
