package frame

import (
	"encoding/binary"
	"math/bits"
)

func Mask(key [4]byte, pos int, b []byte) int {
	pos &= 3
	if len(b) >= 8 {
		k := maskWord(key, pos)
		le := binary.LittleEndian
		for len(b) >= 64 {
			_ = b[63]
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

func maskWord(key [4]byte, pos int) uint64 {
	k := uint64(key[0]) | uint64(key[1])<<8 | uint64(key[2])<<16 | uint64(key[3])<<24
	k |= k << 32
	return bits.RotateLeft64(k, -8*pos)
}
