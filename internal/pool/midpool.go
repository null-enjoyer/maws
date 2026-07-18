package pool

import (
	"math/bits"
	"sync"
)

// The mid tier mirrors the big tier's bounded, mutex-protected free-list for
// medium buffers, under its own per-class cap and total budget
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
	midRetained int64 // total bytes currently pooled, kept <= midBudget; guarded by midMu
)

func midClass(n int) (idx, size int, ok bool) {
	if n < MinMid || n > MaxMid {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1))
	return b - midMinBits, 1 << b, true
}

// GetMid returns a buffer of length n from the mid tier, reusing a recycled buffer when available; see GetBig for the size-class semantics.
// The contents of the returned buffer's [0:n] are undefined - the free-list is
// process-global and reused across connections, so callers must overwrite the
// bytes before exposing them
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

// PutMid returns a buffer to the mid tier, subject to the per-class cap and retained budget; see PutBig for the acceptance rules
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
