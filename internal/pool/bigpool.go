package pool

import (
	"math/bits"
	"sync"
)

// The big tier hands out multi-MiB reassembly buffers (up to 256 MiB) from a
// manually managed, mutex-protected free-list rather than a sync.Pool. sync.Pool
// is drained by the GC, so between messages such a buffer would be reclaimed and
// then re-faulted on the next message, which is ruinous at these sizes. Reuse is
// instead bounded by a fixed total retained budget (bigBudget) and a per-class
// cap (bigPerClass), so the memory held idle is capped independently of the
// number of connections.
const (
	bigMinBits = 21 // smallest big class: 2 MiB
	bigMaxBits = 28 // largest big class: 256 MiB

	MinBig = 1 << bigMinBits // smallest length served by the big tier
	MaxBig = 1 << bigMaxBits // largest length served by the big tier

	bigPerClass = 4 // max buffers retained per size class

	bigBudget = 384 << 20 // max total bytes held idle across all classes
)

// bigBucket is a fixed-size LIFO free-list of buffers for one size class.
type bigBucket struct {
	bufs  [bigPerClass]*[]byte
	count int
}

var (
	bigMu       sync.Mutex
	bigBuckets  [bigMaxBits - bigMinBits + 1]bigBucket
	bigRetained int64 // total bytes currently pooled, kept <= bigBudget; guarded by bigMu
)

// bigClass maps a requested length to its big-tier size class, returning the
// bucket index, the power-of-two capacity buffers in that class carry, and
// whether n falls within the tier. bits.Len(n-1) is the exponent of the
// smallest power of two >= n.
func bigClass(n int) (idx, size int, ok bool) {
	if n < MinBig || n > MaxBig {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1))
	if b < bigMinBits {
		b = bigMinBits
	}
	return b - bigMinBits, 1 << b, true
}

// GetBig returns a buffer of length n. For lengths within the big tier it pops a
// recycled buffer when the class has one, otherwise it allocates a fresh buffer
// at the full class capacity so a later PutBig can recycle it. Lengths outside
// the tier are allocated exactly and never pooled.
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

// PutBig returns a buffer to the big tier. Only buffers whose capacity is a
// power of two within the tier are accepted; the capacity itself encodes the
// class (recovered via TrailingZeros), so exactly-sized buffers from the
// unpooled path are rejected here. A buffer is retained only while both the
// per-class cap and the total budget permit, otherwise it is left for the GC.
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
