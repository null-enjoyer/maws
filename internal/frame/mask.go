package frame

// This file owns the masking primitive: Mask and unexported helpers
// prefixed "mask". The frame header codec lives in frame.go.

import (
	"encoding/binary"
	"math/bits"
)

// Mask XORs b in place with the repeating 4-byte mask key, starting at key
// offset pos&3, per RFC 6455 §5.3. It returns the key offset (always in
// [0, 3]) to continue with, so one logical payload can be masked — or
// unmasked; the transform is its own inverse — across multiple chunks:
//
//	pos = Mask(key, pos, chunk1)
//	pos = Mask(key, pos, chunk2)
//
// is byte-for-byte identical to masking the concatenated buffer once.
//
// The bulk of the buffer is processed eight bytes at a time. There is no
// head loop aligning the data pointer first: detecting pointer alignment
// would itself require unsafe, and binary.LittleEndian.Uint64/PutUint64
// compile to single word load/stores that are alignment-safe on the
// architectures Go supports (byte-level semantics are guaranteed by the
// encoding/binary API regardless).
func Mask(key [4]byte, pos int, b []byte) int {
	pos &= 3
	if len(b) >= 8 {
		k := maskWord(key, pos)
		for len(b) >= 8 {
			binary.LittleEndian.PutUint64(b, binary.LittleEndian.Uint64(b)^k)
			b = b[8:]
		}
		// 8 ≡ 0 (mod 4): whole words leave the key offset unchanged.
	}
	for i := range b {
		b[i] ^= key[(pos+i)&3]
	}
	return (pos + len(b)) & 3
}

// maskWord returns the mask key repeated twice and rotated so that byte i of
// the little-endian encoding of the result equals key[(pos+i)&3], for any
// pos in [0, 3].
func maskWord(key [4]byte, pos int) uint64 {
	k := uint64(key[0]) | uint64(key[1])<<8 | uint64(key[2])<<16 | uint64(key[3])<<24
	k |= k << 32
	return bits.RotateLeft64(k, -8*pos)
}
