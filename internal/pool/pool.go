// Package pool recycles []byte buffers in power-of-two size classes, split into three size tiers, to reduce allocation churn
package pool

import (
	"math/bits"
	"sync"
)

const (
	minBits = 6
	maxBits = 20
)

// MinSize and MaxSize bound the buffer size classes pool serves
const (
	MinSize = 1 << minBits
	MaxSize = 1 << maxBits
)

// pools is the base (small) tier: one sync.Pool per power-of-two size class
// sync.Pool is fine here (unlike the mid/big tiers) because refilling a small
// buffer after the GC drops it is cheap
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

// classIndex maps a length to its size-class index, clamping anything at or
// below MinSize to the smallest class; lengths above MaxSize are unpooled
func classIndex(n int) (int, bool) {
	if n > MaxSize {
		return 0, false
	}
	if n <= MinSize {
		return 0, true
	}
	return bits.Len(uint(n-1)) - minBits, true
}

// Get returns a buffer of length n, drawn from its pooled size class when n is within range and otherwise freshly allocated.
// The contents of the returned buffer's [0:n] are undefined - the free-list is
// process-global and reused across connections, so callers must overwrite the
// bytes before exposing them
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

// Put returns a buffer to its size class; buffers whose capacity is not an in-range power of two are dropped
func Put(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < MinSize || c > MaxSize || c&(c-1) != 0 {
		return
	}
	*p = (*p)[:c]
	pools[bits.TrailingZeros(uint(c))-minBits].Put(p)
}
