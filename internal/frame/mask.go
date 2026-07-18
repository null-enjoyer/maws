package frame

import (
	"encoding/binary"
	"math/bits"
)

// Mask XORs b in place with the 4-byte WebSocket masking key, where pos is the
// key index (mod 4) aligned with b[0]. It returns the key position for the next
// contiguous chunk, so one payload can be masked across several calls
func Mask(key [4]byte, pos int, b []byte) int {
	pos &= 3
	if len(b) >= 8 {
		k := maskWord(key, pos)
		le := binary.LittleEndian
		for len(b) >= 64 {
			_ = b[63] // bounds-check elimination hint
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
	// Fast-path blocks are multiples of 8 = whole 4-byte key cycles, so pos
	// still aligns key[pos] with b[0] for the byte-wise tail
	for i := range b {
		b[i] ^= key[(pos+i)&3]
	}
	return (pos + len(b)) & 3
}

// MaskCopy XORs src with the 4-byte masking key while copying it into dst, a
// single fused pass instead of copy then Mask. pos is the key index (mod 4)
// aligned with src[0]; it returns the key position for the next contiguous
// chunk, as Mask does. dst must be at least len(src) bytes and must not overlap src
func MaskCopy(key [4]byte, pos int, dst, src []byte) int {
	pos &= 3
	total := len(src)
	dst = dst[:total]
	checkNoOverlap(dst, src)
	if total >= 8 {
		k := maskWord(key, pos)
		le := binary.LittleEndian
		for len(src) >= 64 {
			_ = src[63] // bounds-check elimination hints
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
	// Fast-path blocks are multiples of 8 = whole 4-byte key cycles, so pos
	// still aligns key[pos] with src[0] for the byte-wise tail
	for i := range src {
		dst[i] = src[i] ^ key[(pos+i)&3]
	}
	return (pos + total) & 3
}

// maskWord packs the 4-byte key into a 64-bit little-endian word (duplicated
// into the upper 32 bits) rotated so key index pos lands in the lowest byte, so
// XORing an 8-byte payload chunk masks 8 bytes at once while staying key-aligned
func maskWord(key [4]byte, pos int) uint64 {
	k := uint64(key[0]) | uint64(key[1])<<8 | uint64(key[2])<<16 | uint64(key[3])<<24
	k |= k << 32
	return bits.RotateLeft64(k, -8*pos)
}
