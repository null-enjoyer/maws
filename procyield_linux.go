//go:build linux

package ws

import _ "unsafe" // for go:linkname to runtime.procyield

// procyield issues `cycles` CPU PAUSE instructions via the runtime's
// architecture-specific implementation. It is a spin-wait hint to the core
// (reducing power draw and SMT sibling contention versus a bare busy loop) and,
// unlike runtime.Gosched, it does NOT yield the P or enter the scheduler — so a
// shard loop goroutine pausing here keeps its P hot. onReadable uses it to wait
// out a socket's trailing TCP segments without paying an epoll_wait + read syscall
// round-trip per segment. The wall-clock a given `cycles` count costs is
// microarch-dependent (PAUSE latency spans ~10x across CPU generations), so a
// pause count is NOT a portable wall-clock bound — onReadable additionally caps
// coalescing by a nanotime deadline (below) for the hard bound.
//
// This is a //go:linkname to an UNEXPORTED runtime symbol: it is fragile across
// Go releases (the symbol could be renamed or change signature) and is pinned by
// the module's `go 1.25`. The signature `func procyield(cycles uint32)` matches
// runtime/proc and cross-compiles cleanly; do not change the mechanism without
// re-verifying against the target Go version.
//
//go:linkname procyield runtime.procyield
func procyield(cycles uint32)

// nanotime returns the runtime's monotonic clock in nanoseconds (the same cheap
// monotonic source that backs time.Now's monotonic reading). onReadable uses it as
// a PORTABLE wall-clock bound on read-coalescing: because PAUSE latency is
// microarch-dependent (see procyield), a pure pause-count cap cannot bound the
// per-wakeup shard hold portably, but a nanotime deadline can. Like procyield it is
// a //go:linkname to an unexported runtime symbol — fragile across Go versions,
// pinned by the module's `go 1.25`, verified to match the runtime signature and to
// cross-compile.
//
//go:linkname nanotime runtime.nanotime
func nanotime() int64
