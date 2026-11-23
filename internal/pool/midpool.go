package pool

import (
	"math/bits"
	"sync"
)

// The mid tier mirrors the big tier's bounded, mutex-protected free-list under its own per-class cap and budget
const (
	midMinBits = 17 // smallest mid class: 128 KiB
	midMaxBits = 21 // largest mid class: 2 MiB

	MinMid = 1 << midMinBits // smallest length served by the mid tier
	MaxMid = 1 << midMaxBits // largest length served by the mid tier

	midPerClass = 64 // max buffers retained per size class

	midBudget = 256 << 20 // max total bytes held idle across all classes
)

type midBucket struct {
	bufs  [midPerClass]*[]byte
	count int
}

var (
	midMu       sync.Mutex
	midBuckets  [midMaxBits - midMinBits + 1]midBucket
	midRetained int64 // total bytes currently pooled, kept <= midBudget, guarded by midMu
)

func midClass(n int) (idx, size int, ok bool) {
	if n < MinMid || n > MaxMid {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1))
	return b - midMinBits, 1 << b, true
}

// GetMid returns a buffer of length n from the mid tier, reusing a recycled buffer when available. See GetBig for the size-class semantics.
// Contents of [0:n] are undefined - the free-list is process-global and reused
// across connections, so callers must overwrite before exposing the bytes.
func GetMid(n int) *[]byte {
	idx, size, ok := midClass(n)
	if !ok {
		b := make([]byte, n)
		return &b
	}
	midMu.Lock()
	bk := &midBuckets[idx]
	if bk.count > 0 {
		bk.count--
		p := bk.bufs[bk.count]
		bk.bufs[bk.count] = nil
		midRetained -= int64(cap(*p))
		midMu.Unlock()
		*p = (*p)[:n]
		return p
	}
	midMu.Unlock()
	b := make([]byte, n, size)
	return &b
}

// PutMid returns a buffer to the mid tier, subject to the per-class cap and retained budget. See PutBig for the acceptance rules
func PutMid(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < MinMid || c > MaxMid || c&(c-1) != 0 {
		return
	}
	idx := bits.TrailingZeros(uint(c)) - midMinBits
	midMu.Lock()
	bk := &midBuckets[idx]
	if bk.count < midPerClass && midRetained+int64(c) <= midBudget {
		*p = (*p)[:c]
		bk.bufs[bk.count] = p
		bk.count++
		midRetained += int64(c)
	}
	midMu.Unlock()
}

// smallMax is the largest request GetMsg serves from the base tier
const smallMax = 64 << 10

// MsgClass returns the capacity GetMsg allocates for n, n <= MaxMid
func MsgClass(n int) int {
	if n <= smallMax {
		if n <= MinSize {
			return MinSize
		}
		return 1 << bits.Len(uint(n-1))
	}
	if n <= MinMid {
		return MinMid
	}
	return 1 << bits.Len(uint(n-1))
}

// MsgFits reports whether GetMsg(n) may serve output bounded by limit (<= 0
// means none). Base-tier classes are exempt: they never exceed 64 KiB or twice
// n, and the caller enforces the limit on the bytes written.
func MsgFits(n, limit int) bool {
	return n <= smallMax || ClassFits(n, limit)
}

// ClassFits reports whether the capacity of GetMsg(n) is within limit (<= 0
// means none)
func ClassFits(n, limit int) bool {
	return limit <= 0 || MsgClass(n) <= limit
}

// GetMsg returns a buffer of length n, n <= MaxMid, for one message: from the
// base tier up to 64 KiB, else from the mid tier with at least MinMid capacity.
// Return it with PutMsg.
func GetMsg(n int) *[]byte {
	if n <= smallMax {
		return Get(n)
	}
	p := GetMid(max(n, MinMid))
	*p = (*p)[:n]
	return p
}

// PutMsg returns a buffer to the tier its capacity belongs to
func PutMsg(p *[]byte) {
	if p == nil {
		return
	}
	if cap(*p) < MinMid {
		Put(p)
	} else {
		PutMid(p)
	}
}

// DecayHint folds a message size into a size hint that follows growth at once
// and shrinks by an eighth of the gap per message
func DecayHint(hint, n int) int {
	if n >= hint {
		return n
	}
	return hint - (hint-n)>>3
}
