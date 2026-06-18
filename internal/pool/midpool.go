package pool

import (
	"math/bits"
	"sync"
)

// Mid-buffer free-list: a bounded, GC-surviving pool for the MID-band scratch
// buffers (128 KiB .. 2 MiB) that a permessage-deflate echo connection grows and
// drops every large message — compBuf (compressed input), inflated (decompressed
// output), and writeCompBuf (compressed echo output). It is the fix for the
// 128 KiB-1 MiB deflate echo allocation gap (the 64 KiB-2 MiB band has no shared
// pool today: bigpool starts at 2 MiB, the per-conn shrink thresholds end at
// 64/128 KiB).
//
// It is a structural clone of bigpool (same struct/mutex/budget/no-alias contract,
// same exact-class no-over-adopt Get, same no-zeroing reuse, same retained-byte
// budget guard); only the constants and identifiers change.
//
// # Disjointness from bigpool
//
// A buffer obtained via GetMid is ALWAYS returned via PutMid — routing is by
// façade, never by inspecting global state — so the fact that midpool's top class
// (2 MiB) numerically equals bigpool's bottom class (MinBig) is irrelevant: the
// two free-lists have independent buckets and independent accounting. The deflate
// scratch buffers use only GetMid/PutMid; msgBuf reassembly uses only
// GetBig/PutBig. No crossing.
//
// # Why not the sync.Pool size classes
//
// sync.Pool is cleared on every GC, and a large-deflate echo workload triggers a
// GC between messages (the ~1.4 MB/op churn fires GC roughly every 3 messages), so
// a sync.Pool would never retain the mid buffer across two messages — defeating
// reuse, the root cause of the gap. A plain struct of fixed slots guarded by a
// mutex survives GC, so the buffer is still there for the next message and is
// handed back WITHOUT re-zeroing.
//
// # DoS bound (M3 / R3 invariant)
//
// The free-list is a single package-global, NOT per-connection. It retains at most
// midBudget bytes in total — a fixed compile-time constant, INDEPENDENT of the
// connection count N. Idle connections pin zero mid bytes (a Parser/Conn holds no
// mid buffer between messages; it returns the buffer here on delivery/write).
// PutMid refuses to cache a buffer that would push the running retained total past
// midBudget, so the bound holds for any number of distinct sizes an adversary
// cycles through. Combined with bigBudget (384 MiB) the whole-process retained
// scratch ceiling is a fixed 640 MiB. This is categorically different from the
// per-conn N×peak pinning that raising shrinkPeak's threshold would reintroduce.
//
// # No-alias contract
//
// A buffer handed out by GetMid is owned EXCLUSIVELY by the caller (a single shard
// loop goroutine) until it is returned by PutMid; the mutex serializes the hand-off
// and no two goroutines ever touch a buffer's bytes concurrently. The caller MUST
// return the buffer only after every in-flight reader of it has finished. For the
// Engine: compBuf and writeCompBuf are dead at/before delivery, but `inflated` is
// delivered to sink.Message AFTER endMessage, so it uses a detach-then-defer Put
// (mirroring bigRef in parser.go). Reuse is correct without re-zeroing because
// every consumer slices the buffer to the exact message length before reading.

const (
	// midMinBits/midMaxBits bound the pooled mid size classes: 128 KiB up to
	// 2 MiB. The 128 KiB floor sits STRICTLY ABOVE the 64 KiB won-band shrink cap
	// (peakBufThreshold), so the pool never holds a buffer the won ≤64 KiB deflate
	// band would use — every won size stays on the per-conn retain path
	// byte-identical. The 2 MiB ceiling catches the 1 MiB message's ~1.05 MiB
	// compressed body. Outside [128 KiB, 2 MiB] buffers are made fresh and dropped.
	midMinBits = 17 // 128 KiB
	midMaxBits = 21 // 2 MiB

	// MinMid and MaxMid are the smallest and largest pooled mid-class sizes
	// (exported: the parser/conn hook sites gate on them).
	MinMid = 1 << midMinBits // 128 KiB
	MaxMid = 1 << midMaxBits // 2 MiB

	// midPerClass caps the buffers retained per size class. The Engine checks out
	// ≤ nShards buffers per role and ≤ ~3·nShards distinct roles at once, so 64
	// covers ≥ 3·nShards for nShards ≤ 21; the binding limit is the global byte
	// budget below. A small count also bounds the per-class slot array.
	midPerClass = 64

	// midBudget is the HARD ceiling on total bytes retained across the whole mid
	// free-list — fixed and independent of connection count N. Sized to hold the
	// simultaneous mid working set (≤ 3·nShards buffers, ~96 MiB at nShards=16 in
	// the 1 MiB band) plus warm slack for fleet-wide reuse; filling all 5 classes
	// to midPerClass tops out at ~248 MiB ≈ the budget, so the two limits are
	// mutually consistent. A server that never echoes a ≥128 KiB compressed message
	// retains zero.
	midBudget = 256 << 20 // 256 MiB
)

type midBucket struct {
	bufs  [midPerClass]*[]byte
	count int
}

var (
	midMu       sync.Mutex
	midBuckets  [midMaxBits - midMinBits + 1]midBucket // 5 classes: 128K/256K/512K/1M/2M
	midRetained int64                                  // bytes currently cached across all buckets (guarded by midMu)
)

// midClass returns the index of the smallest mid class >= n and that class's byte
// size, or ok=false when n is outside [MinMid, MaxMid].
func midClass(n int) (idx, size int, ok bool) {
	if n < MinMid || n > MaxMid {
		return 0, 0, false
	}
	b := bits.Len(uint(n - 1)) // ceil(log2(n)) for n>1
	if b < midMinBits {
		b = midMinBits
	}
	return b - midMinBits, 1 << b, true
}

// GetMid returns a *[]byte whose backing array has capacity == the smallest mid
// class >= n and length n, reused from the free-list when a buffer of THAT EXACT
// class is available (the win: no zeroing) else freshly allocated. When n is
// outside [MinMid, MaxMid] it returns a fresh make(n) that the matching PutMid will
// simply drop.
//
// Like GetBig it serves only the exact class and does NOT adopt a buffer from a
// larger class: the caller's pre-size hint (the declared frame length / the
// per-conn inflatedHint) requests the matching class directly, so the exact-class
// lookup hits without over-allocating in-flight memory for a sub-peak message.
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
		*p = (*p)[:n] // cap == size >= n; no zeroing
		return p
	}
	midMu.Unlock()
	b := make([]byte, n, size)
	return &b
}

// PutMid returns a mid buffer to the free-list for reuse. It is dropped (left to
// GC) when its capacity is not an exact mid class, the class bucket is full, or
// caching it would exceed the global retained-byte budget — so total retained
// memory never exceeds midBudget regardless of how many connections exist. A nil
// pointer is ignored. The caller must not touch the buffer after handing it back.
func PutMid(p *[]byte) {
	if p == nil {
		return
	}
	c := cap(*p)
	if c < MinMid || c > MaxMid || c&(c-1) != 0 {
		return // not an exact pooled class (or out of range): drop to GC.
	}
	idx := bits.TrailingZeros(uint(c)) - midMinBits
	midMu.Lock()
	bk := &midBuckets[idx]
	// The per-class slot cap (midPerClass) is the PRIMARY bound: 64 slots × 5 classes
	// tops out at ~248 MiB < midBudget, so it binds first under today's constants. The
	// midRetained+c <= midBudget term is a second-line/defensive bound that guards a
	// future midPerClass or class-count raise — it is not exercised as written today.
	if bk.count < midPerClass && midRetained+int64(c) <= midBudget {
		*p = (*p)[:c]
		bk.bufs[bk.count] = p
		bk.count++
		midRetained += int64(c)
	}
	midMu.Unlock()
}
