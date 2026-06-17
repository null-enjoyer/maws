package pool

import (
	"math/bits"
	"sync"
)

// Big-buffer free-list: a bounded, GC-surviving pool for the LARGE reassembly
// buffers (above the 1 MiB size-class ceiling) that an Engine connection builds
// when it reassembles a multi-hundred-MiB message out of thousands of small
// fragments. It is the Phase-3 fix for the huge-message reassembly cost.
//
// # Why not the sync.Pool size classes
//
// sync.Pool is cleared on every GC, and a huge-message echo workload triggers a
// GC between messages, so a sync.Pool would never retain the big buffer across
// two messages — defeating reuse. A plain struct of fixed slots guarded by a
// mutex survives GC, so the 256 MiB buffer is still there for the next message
// and is handed back WITHOUT re-zeroing. That zeroing (runtime.memclrNoHeapPointers
// on a freshly make-d, over-allocated buffer) is the dominant profiled cost of
// the 256 MiB case; eliminating it is the whole point of this pool.
//
// # DoS bound (M3 invariant)
//
// The free-list is a single package-global, NOT per-connection. It retains at
// most bigBudget bytes in total — a fixed compile-time constant, INDEPENDENT of
// the connection count N. Idle connections pin zero big bytes (a Parser holds no
// big buffer between messages; it returns the buffer here on delivery). PutBig
// refuses to cache a buffer that would push the running retained total past
// bigBudget, so the bound holds for any number of distinct large sizes an
// adversary cycles through. This is categorically different from the per-conn
// N×peak pinning that shrinkPeak exists to prevent.
//
// # No-alias contract
//
// A buffer handed out by GetBig is owned EXCLUSIVELY by the caller (a single
// shard loop goroutine) until it is returned by PutBig; the mutex serializes the
// hand-off and no two goroutines ever touch a buffer's bytes concurrently. The
// caller MUST return the buffer only after every in-flight reader of it has
// finished (for the Engine: after sink.Message returns, since the inline echo
// write has by then either fully written the payload or COPIED its tail into the
// per-conn queue). Reuse is correct without re-zeroing because every delivery
// slices the buffer to the exact message length, so a later message never reads
// stale tail bytes.

const (
	// bigMinBits/bigMaxBits bound the pooled big size classes: 2 MiB up to
	// 256 MiB. Below 2 MiB the existing ≤1 MiB sync.Pool / fresh-make geometric
	// path handles reassembly (and every won benchmark size, ≤1 MiB messages
	// included, stays there byte-identical). Above 256 MiB buffers are made fresh
	// and never recycled — such messages are rare and pooling them would blow the
	// budget.
	bigMinBits = 21 // 2 MiB
	bigMaxBits = 28 // 256 MiB

	// MinBig and MaxBig are the smallest and largest pooled big-class sizes.
	MinBig = 1 << bigMinBits // 2 MiB
	MaxBig = 1 << bigMaxBits // 256 MiB

	// bigPerClass caps the buffers retained per size class. The binding limit is
	// usually the global byte budget below (a class of huge buffers self-limits
	// well under this count), but a small count also bounds the per-class slot
	// array. 4 covers the benchmark's largest concurrent-connection count.
	bigPerClass = 4

	// bigBudget is the HARD ceiling on total bytes retained across the whole big
	// free-list — fixed and independent of connection count. Sized to hold one
	// 256 MiB working buffer with headroom for a mixed 64/128 MiB working set; a
	// server that never echoes >2 MiB messages retains zero.
	bigBudget = 384 << 20 // 384 MiB
)

type bigBucket struct {
	bufs  [bigPerClass]*[]byte
	count int
}

var (
	bigMu       sync.Mutex
	bigBuckets  [bigMaxBits - bigMinBits + 1]bigBucket
	bigRetained int64 // bytes currently cached across all buckets (guarded by bigMu)
)

// bigClass returns the index of the smallest big class >= n and that class's byte
// size, or ok=false when n is outside [MinBig, MaxBig].
func bigClass(n int) (idx, size int, ok bool) {
	if n < MinBig || n > MaxBig {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1)) // ceil(log2(n)) for n>1
	if b < bigMinBits {
		b = bigMinBits
	}
	return b - bigMinBits, 1 << b, true
}

// GetBig returns a *[]byte whose backing array has capacity == the smallest big
// class >= n and length n, reused from the free-list when a buffer of THAT EXACT
// class is available (the win: no zeroing) else freshly allocated. When n is
// outside [MinBig, MaxBig] it returns a fresh make(n) that the matching PutBig
// will simply drop.
//
// It deliberately serves only the exact class and does NOT adopt a buffer from a
// larger class: a caller asking for n wants ~n bytes, and handing it a much larger
// cached buffer would over-allocate in-flight memory for a sub-peak message (e.g.
// a 3 MiB message after a 256 MiB one grabbing the cached 256 MiB buffer). Warm
// reuse for a steady-size connection is instead driven by the parser's per-conn
// peakHint, which requests the matching class directly, so the exact-class lookup
// hits without over-adopting.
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
		*p = (*p)[:n] // cap == size >= n; no zeroing
		return p
	}
	bigMu.Unlock()
	b := make([]byte, n, size)
	return &b
}

// PutBig returns a big buffer to the free-list for reuse. It is dropped (left to
// GC) when its capacity is not an exact big class, the class bucket is full, or
// caching it would exceed the global retained-byte budget — so total retained
// memory never exceeds bigBudget regardless of how many connections exist. A nil
// pointer is ignored. The caller must not touch the buffer after handing it back.
func PutBig(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < MinBig || c > MaxBig || c&(c-1) != 0 {
		return // not an exact pooled class (or out of range): drop to GC.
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
