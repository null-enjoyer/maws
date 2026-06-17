// Package pool provides a power-of-two size-class byte-buffer pool tuned for
// the websocket hot paths: per-message write staging, read scratch, and
// compression scratch. It is the allocation-avoidance backbone shared by the
// blocking Conn and the epoll Engine.
//
// Design notes (from the perf research):
//   - Buffers are pooled by power-of-two SIZE CLASS, so a Get for any n maps
//     to one of a small fixed set of sync.Pools — O(1), no map, no lock beyond
//     sync.Pool's own per-P sharding (whose poolLocal is already cache-line
//     padded, so no manual sharding is needed here).
//   - The pools store *[]byte, never []byte. Putting a []byte by value boxes
//     the 3-word slice header into the any interface, heap-allocating on every
//     Put; a *[]byte is a single pointer and boxes for free. This is the
//     single most important detail for a zero-alloc Put.
//   - Put recycles a buffer ONLY when its capacity is an exact class size.
//     Odd-capacity or oversized buffers are dropped (left to GC) so a class
//     pool never fills with mismatched buffers that a later Get would have to
//     reject or grow — the pollution that silently defeats pooling.
package pool

import (
	"math/bits"
	"sync"
)

const (
	// minBits/maxBits bound the pooled size classes: 64 B up to 1 MiB. Below
	// 64 B the allocation is too cheap to bother pooling; above 1 MiB the
	// retained memory outweighs the reuse (and such buffers are rare — only
	// pathologically large single frames), so those are allocated fresh and
	// never recycled.
	minBits = 6
	maxBits = 20

	// MinSize and MaxSize are the smallest and largest pooled class sizes.
	MinSize = 1 << minBits // 64 B
	MaxSize = 1 << maxBits // 1 MiB
)

// pools[i] holds buffers of capacity 1<<(minBits+i).
var pools [maxBits - minBits + 1]sync.Pool

func init() {
	for i := range pools {
		size := 1 << (minBits + i)
		pools[i].New = func() any {
			b := make([]byte, size)
			return &b
		}
	}
}

// classIndex returns the pools index of the smallest class that fits n and
// whether n is poolable at all (false when n exceeds MaxSize).
func classIndex(n int) (int, bool) {
	if n > MaxSize {
		return 0, false
	}
	if n <= MinSize {
		return 0, true
	}
	// bits.Len(n-1) is ceil(log2(n)) for n>1: the exponent of the smallest
	// power of two >= n.
	return bits.Len(uint(n-1)) - minBits, true
}

// Get returns a buffer whose length is exactly n and whose capacity is the
// smallest pooled class >= n (or exactly n when n > MaxSize, in which case the
// buffer is freshly allocated and will not be recycled by Put). The returned
// *[]byte must be handed back to Put to be reused; its contents are arbitrary.
func Get(n int) *[]byte {
	idx, ok := classIndex(n)
	if !ok {
		b := make([]byte, n)
		return &b
	}
	p := pools[idx].Get().(*[]byte)
	*p = (*p)[:n]
	return p
}

// Put returns a buffer to its size-class pool. Buffers whose capacity is not
// an exact pooled class size (including oversized non-pooled buffers from a
// Get(n>MaxSize)) are dropped so the class pools stay homogeneous. Put is safe
// to call with a buffer obtained from anywhere; a nil pointer is ignored.
func Put(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < MinSize || c > MaxSize || c&(c-1) != 0 {
		return
	}
	// Restore the full class length so the next Get reslices from a complete
	// buffer rather than a previously shortened one.
	*p = (*p)[:c]
	pools[bits.TrailingZeros(uint(c))-minBits].Put(p)
}
