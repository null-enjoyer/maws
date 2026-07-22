package pool

import (
	"math/bits"
	"sync"
)

// The big tier hands out multi-MiB reassembly buffers (up to 256 MiB) through
// two layers per class. A sync.Pool front absorbs the full working set under
// sustained load so free-list overflow is recycled instead of becoming garbage.
// A bounded mutex-protected free-list (bigPerClass, bigBudget) backstops it
// across GC cycles so sparse large-message traffic never re-faults from zero,
// and once traffic stops the GC reclaims everything above that bound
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
	bigRetained int64 // total bytes currently pooled, kept <= bigBudget, guarded by bigMu

	// per-class sync.Pool front, fed only by PutBig overflow
	bigSyncPools [bigMaxBits - bigMinBits + 1]sync.Pool
)

// bigClass maps a length to its big-tier size class (bucket index, power-of-two capacity, in-tier)
func bigClass(n int) (idx, size int, ok bool) {
	if n < MinBig || n > MaxBig {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1))
	return b - bigMinBits, 1 << b, true
}

// GetBig returns a buffer of length n. Within the big tier it reuses a pooled
// buffer or allocates one at full class capacity so PutBig can recycle it.
// Lengths outside the tier are allocated exactly and never pooled. Contents of
// [0:n] are undefined - the pool is process-global and reused across
// connections, so callers must overwrite before exposing the bytes.
func GetBig(n int) *[]byte {
	idx, size, ok := bigClass(n)
	if !ok {
		b := make([]byte, n)
		return &b
	}
	// buffers enter a class sync.Pool only via PutBig, so a hit is guaranteed
	// to have the class capacity
	if v := bigSyncPools[idx].Get(); v != nil {
		p := v.(*[]byte)
		*p = (*p)[:n]
		return p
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
// buffers are rejected. The free-list retains it while the per-class cap and
// total budget permit, overflow goes to the class sync.Pool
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
		bigMu.Unlock()
		return
	}
	bigMu.Unlock()
	*p = (*p)[:c]
	bigSyncPools[idx].Put(p)
}
