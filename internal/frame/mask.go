package frame

import (
	"encoding/binary"
	"math/bits"
)

// Mask XORs b in place with the 4-byte WebSocket masking key, where pos is the
// index (mod 4) of the key byte aligned with b[0]. It returns the key position
// for the next contiguous chunk, so one payload can be masked across several
// calls.
func Mask(key [4]byte, pos int, b []byte) int {
	pos &= 3
	if len(b) >= 8 {
		// Fast path: mask 8 bytes per XOR using the key packed into a 64-bit word.
		k := maskWord(key, pos)
		le := binary.LittleEndian
		for len(b) >= 64 {
			_ = b[63] // bounds-check elimination hint for the indexed slices below
			le.PutUint64(b[0:8], le.Uint64(b[0:8])^k)
			le.PutUint64(b[8:16], le.Uint64(b[8:16])^k)
			le.PutUint64(b[16:24], le.Uint64(b[16:24])^k)
			le.PutUint64(b[24:32], le.Uint64(b[24:32])^k)
			le.PutUint64(b[32:40], le.Uint64(b[32:40])^k)
			le.PutUint64(b[40:48], le.Uint64(b[40:48])^k)
			le.PutUint64(b[48:56], le.Uint64(b[48:56])^k)
			le.PutUint64(b[56:64], le.Uint64(b[56:64])^k)
			b = b[64:]
		}
		if len(b) >= 32 {
			_ = b[31]
			le.PutUint64(b[0:8], le.Uint64(b[0:8])^k)
			le.PutUint64(b[8:16], le.Uint64(b[8:16])^k)
			le.PutUint64(b[16:24], le.Uint64(b[16:24])^k)
			le.PutUint64(b[24:32], le.Uint64(b[24:32])^k)
			b = b[32:]
		}
		for len(b) >= 8 {
			le.PutUint64(b, le.Uint64(b)^k)
			b = b[8:]
		}
	}
	// Each fast-path block is a multiple of 8, hence a whole number of 4-byte
	// key cycles, so pos still aligns key[pos] with b[0] for the byte-wise tail
	// and for the returned next position.
	for i := range b {
		b[i] ^= key[(pos+i)&3]
	}
	return (pos + len(b)) & 3
}

// MaskCopy XORs src with the 4-byte masking key while copying it into dst — a
// single fused pass instead of copy followed by Mask, halving memory traffic on
// the coalescing paths. pos is the key index (mod 4) aligned with src[0]; the
// return value is the key position for the next contiguous chunk, exactly as
// Mask returns. dst must be at least len(src) bytes and must not overlap src.
func MaskCopy(key [4]byte, pos int, dst, src []byte) int {
	pos &= 3
	total := len(src)
	dst = dst[:total]
	if total >= 8 {
		// Fast path: mask 8 bytes per XOR using the key packed into a 64-bit word.
		k := maskWord(key, pos)
		le := binary.LittleEndian
		for len(src) >= 64 {
			_ = src[63] // bounds-check elimination hints for the indexed slices below
			_ = dst[63]
			le.PutUint64(dst[0:8], le.Uint64(src[0:8])^k)
			le.PutUint64(dst[8:16], le.Uint64(src[8:16])^k)
			le.PutUint64(dst[16:24], le.Uint64(src[16:24])^k)
			le.PutUint64(dst[24:32], le.Uint64(src[24:32])^k)
			le.PutUint64(dst[32:40], le.Uint64(src[32:40])^k)
			le.PutUint64(dst[40:48], le.Uint64(src[40:48])^k)
			le.PutUint64(dst[48:56], le.Uint64(src[48:56])^k)
			le.PutUint64(dst[56:64], le.Uint64(src[56:64])^k)
			src = src[64:]
			dst = dst[64:]
		}
		if len(src) >= 32 {
			_ = src[31]
			_ = dst[31]
			le.PutUint64(dst[0:8], le.Uint64(src[0:8])^k)
			le.PutUint64(dst[8:16], le.Uint64(src[8:16])^k)
			le.PutUint64(dst[16:24], le.Uint64(src[16:24])^k)
			le.PutUint64(dst[24:32], le.Uint64(src[24:32])^k)
			src = src[32:]
			dst = dst[32:]
		}
		for len(src) >= 8 {
			le.PutUint64(dst, le.Uint64(src)^k)
			src = src[8:]
			dst = dst[8:]
		}
	}
	// Each fast-path block is a multiple of 8, hence a whole number of 4-byte
	// key cycles, so pos still aligns key[pos] with src[0] for the byte-wise tail
	// and for the returned next position.
	for i := range src {
		dst[i] = src[i] ^ key[(pos+i)&3]
	}
	return (pos + total) & 3
}

// maskWord packs the 4-byte key into a 64-bit little-endian word, duplicates it
// into the upper 32 bits, then rotates it so the byte at key index pos lands in
// the lowest position. XORing a little-endian 8-byte chunk of the payload
// against this word masks 8 bytes at once while staying aligned with the key.
func maskWord(key [4]byte, pos int) uint64 {
	k := uint64(key[0]) | uint64(key[1])<<8 | uint64(key[2])<<16 | uint64(key[3])<<24
	k |= k << 32
	return bits.RotateLeft64(k, -8*pos)
}
