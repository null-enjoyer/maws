package pool

import (
	"math/bits"
	"sync"
)

const (
	midMinBits = 17
	midMaxBits = 21

	MinMid = 1 << midMinBits
	MaxMid = 1 << midMaxBits

	midPerClass = 64

	midBudget = 256 << 20
)

type midBucket struct {
	bufs  [midPerClass]*[]byte
	count int
}

var (
	midMu       sync.Mutex
	midBuckets  [midMaxBits - midMinBits + 1]midBucket
	midRetained int64
)

func midClass(n int) (idx, size int, ok bool) {
	if n < MinMid || n > MaxMid {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1))
	if b < midMinBits {
		b = midMinBits
	}
	return b - midMinBits, 1 << b, true
}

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
