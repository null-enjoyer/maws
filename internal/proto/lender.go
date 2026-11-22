package proto

import "math/bits"

const (
	lendMinShift = 9  // class 0 holds capacities below 1 KiB
	lendMaxShift = 16 // 64 KiB, the heap reassembly tier
	lendClasses  = lendMaxShift - lendMinShift + 1
	// lendScan bounds the first-fit search within one class
	lendScan = 4
	// lendIdleTicks is the number of consecutive idle polls before the free
	// list is halved, once per further idle poll
	lendIdleTicks = 10
)

// Lender recycles heap-tier reassembly buffers across the parsers of one event
// loop, so a buffer is held only while its message is incomplete.
//
// The quota is the sum of each live parser's heap reassembly capacity, at most
// 64 KiB per parser. Free buffers are kept only while free plus lent capacity
// fits the quota, and consecutive idle polls release them. Split frames borrow
// power-of-two sizes, so a non-power-of-two partial message can hold up to about
// 2x its exact size in flight, within the read limit and the 64 KiB tier.
// It is not safe for concurrent use. The zero value is ready.
type Lender struct {
	free      [lendClasses][][]byte // by floor power-of-two class of capacity
	freeBytes int
	lentBytes int
	quota     int
	idle      int
}

func lendClass(n int) int {
	k := bits.Len(uint(n)) - 1 - lendMinShift
	if k < 0 {
		return 0
	}
	return k
}

// get returns an empty buffer with capacity of at least n, n <= 64 KiB. It
// tries the floor class of n, then one buffer of each larger class. A miss
// allocates exactly n and drops free buffers that no longer fit the quota.
func (l *Lender) get(n int) []byte {
	k := lendClass(n)
	s := l.free[k]
	for i := len(s) - 1; i >= 0 && i >= len(s)-lendScan; i-- {
		if cap(s[i]) >= n {
			return l.take(k, i)
		}
	}
	for j := k + 1; j < lendClasses; j++ {
		if s := l.free[j]; len(s) > 0 {
			return l.take(j, len(s)-1)
		}
	}
	l.lentBytes += n
	if l.freeBytes > l.quota-l.lentBytes {
		l.trim(l.quota - l.lentBytes)
	}
	return make([]byte, 0, n)
}

func (l *Lender) take(k, i int) []byte {
	s := l.free[k]
	b := s[i]
	last := len(s) - 1
	s[i] = s[last]
	s[last] = nil
	l.free[k] = s[:last]
	l.freeBytes -= cap(b)
	l.lentBytes += cap(b)
	return b[:0]
}

// release ends the loan of b without taking it back
func (l *Lender) release(b []byte) { l.lentBytes -= cap(b) }

// keep takes back a released buffer while free plus lent capacity fits the quota
func (l *Lender) keep(b []byte) {
	c := cap(b)
	if c == 0 || c > 1<<lendMaxShift || l.freeBytes+l.lentBytes+c > l.quota {
		return
	}
	k := lendClass(c)
	l.free[k] = append(l.free[k], b[:0])
	l.freeBytes += c
}

// put ends the loan of b and takes it back if it fits
func (l *Lender) put(b []byte) {
	l.release(b)
	l.keep(b)
}

// adjust changes the quota by delta and drops free buffers that no longer fit
func (l *Lender) adjust(delta int) {
	l.quota += delta
	if delta < 0 {
		l.trim(l.quota - l.lentBytes)
	}
}

// Active records a poll that returned events
func (l *Lender) Active() { l.idle = 0 }

// Idle records a poll without events. After lendIdleTicks consecutive idle
// polls each further one halves the free list.
func (l *Lender) Idle() {
	l.idle++
	if l.idle >= lendIdleTicks && l.freeBytes > 0 {
		l.trim(l.freeBytes / 2)
	}
}

// trim drops free buffers, largest classes first, until freeBytes <= keep
func (l *Lender) trim(keep int) {
	for k := lendClasses - 1; k >= 0 && l.freeBytes > keep; k-- {
		s := l.free[k]
		for len(s) > 0 && l.freeBytes > keep {
			last := len(s) - 1
			l.freeBytes -= cap(s[last])
			s[last] = nil
			s = s[:last]
		}
		if len(s) == 0 {
			s = nil
		}
		l.free[k] = s
	}
}
