package pool

import (
	"math/bits"
	"sync"
)

// The big tier hands out multi-MiB reassembly buffers (up to 256 MiB) from a
// mutex-protected free-list rather than a sync.Pool: the GC would drain a
// sync.Pool between messages and re-fault the buffer, ruinous at these sizes
// Idle memory is instead bounded by bigBudget (total) and bigPerClass (per class)
const (
	bigMinBits = 22 // smallest big class: 4 MiB
	bigMaxBits = 28 // largest big class: 256 MiB

	// MinBig is MaxMid+1 so the mid and big tiers never share a size class: a
	// 2 MiB buffer is owned solely by the mid tier. Lengths in (MaxMid, 4 MiB]
	// round up to the 4 MiB class
	MinBig = MaxMid + 1      // smallest length served by the big tier
	MaxBig = 1 << bigMaxBits // largest length served by the big tier

	bigPerClass = 4 // max buffers retained per size class

	bigBudget = 384 << 20 // max total bytes held idle across all classes
)

// bigBucket is a fixed-size LIFO free-list of buffers for one size class
type bigBucket struct {
	bufs  [bigPerClass]*[]byte
	count int
}

var (
	bigMu       sync.Mutex
	bigBuckets  [bigMaxBits - bigMinBits + 1]bigBucket
	bigRetained int64 // total bytes currently pooled, kept <= bigBudget; guarded by bigMu
)

// bigClass maps a length to its big-tier size class: bucket index, the
// power-of-two class capacity, and whether n falls within the tier
func bigClass(n int) (idx, size int, ok bool) {
	if n < MinBig || n > MaxBig {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1))
	return b - bigMinBits, 1 << b, true
}

// GetBig returns a buffer of length n. Within the big tier it reuses a pooled
// buffer or allocates one at full class capacity so PutBig can later recycle it;
// lengths outside the tier are allocated exactly and never pooled.
// The contents of the returned buffer's [0:n] are undefined - the free-list is
// process-global and reused across connections, so callers must overwrite the
// bytes before exposing them
func GetBig(n int) *[]byte {
	idx, size, ok := bigClass(n)
	if !ok {
		b := make([]byte, n)
		return &b
	}
	bigMu.Lock()
	bk := &bigBuckets[idx]
	if bk.count > 0 {
		bk.count--
		p := bk.bufs[bk.count]
		bk.bufs[bk.count] = nil
		bigRetained -= int64(cap(*p))
		bigMu.Unlock()
		*p = (*p)[:n]
		return p
	}
	bigMu.Unlock()
	b := make([]byte, n, size) // capacity = class size so PutBig can pool it
	return &b
}

// PutBig returns a buffer to the big tier. Only capacities that are an in-tier
// power of two are accepted (the capacity encodes the class), so exactly-sized
// buffers are rejected. A buffer is retained only while the per-class cap and
// total budget permit
func PutBig(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < MinBig || c > MaxBig || c&(c-1) != 0 {
		return
	}
	idx := bits.TrailingZeros(uint(c)) - bigMinBits
	bigMu.Lock()
	bk := &bigBuckets[idx]
	if bk.count < bigPerClass && bigRetained+int64(c) <= bigBudget {
		*p = (*p)[:c]
		bk.bufs[bk.count] = p
		bk.count++
		bigRetained += int64(c)
	}
	bigMu.Unlock()
}
