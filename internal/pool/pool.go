package pool

import (
	"math/bits"
	"sync"
)

const (
	minBits = 6
	maxBits = 20

	MinSize = 1 << minBits
	MaxSize = 1 << maxBits
)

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

func classIndex(n int) (int, bool) {
	if n > MaxSize {
		return 0, false
	}
	if n <= MinSize {
		return 0, true
	}
	return bits.Len(uint(n-1)) - minBits, true
}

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
