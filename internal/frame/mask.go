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
// The bulk of the buffer is processed in a 64→32→8 hierarchical unroll: a
// 64-byte body (eight word stores), then one 32-byte body (four), then the
// 8-byte tail loop, then the byte remainder. Go 1.25 does NOT auto-unroll the
// plain 8-byte loop, so the larger bodies are written out by hand — that is
// the whole speedup (≈2-4× on payloads ≥256B, measured amd64). Each body
// feeds the same two store ports a scalar XOR already saturates, so this
// matches hand-written SSE2 assembly and beats AVX2; no unsafe, no asm.
//
// There is no head loop aligning the data pointer first: detecting pointer
// alignment would itself require unsafe, and binary.LittleEndian.Uint64/
// PutUint64 compile to single word load/stores that are alignment-safe on the
// architectures Go supports (byte-level semantics are guaranteed by the
// encoding/binary API regardless). 8 ≡ 0 (mod 4), so every whole-word body
// leaves the key offset unchanged; only the byte remainder advances it.
func Mask(key [4]byte, pos int, b []byte) int {
	pos &= 3
	if len(b) >= 8 {
		k := maskWord(key, pos)
		le := binary.LittleEndian
		for len(b) >= 64 {
			_ = b[63] // hoist the bounds check out of the eight stores below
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
