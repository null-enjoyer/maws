package pool

import (
	"math/bits"
	"sync"
)

const (
	bigMinBits = 21
	bigMaxBits = 28

	MinBig = 1 << bigMinBits
	MaxBig = 1 << bigMaxBits

	bigPerClass = 4

	bigBudget = 384 << 20
)

type bigBucket struct {
	bufs  [bigPerClass]*[]byte
	count int
}

var (
	bigMu       sync.Mutex
	bigBuckets  [bigMaxBits - bigMinBits + 1]bigBucket
	bigRetained int64
)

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
	b := make([]byte, n, size)
	return &b
}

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
