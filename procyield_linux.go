//go:build linux

package maws

// The blank import of unsafe is required to use //go:linkname, which lets us
// bind these declarations to unexported runtime symbols. We reach into the
// runtime instead of using the standard library because:
//
//   - runtime.procyield emits the CPU's PAUSE instruction directly, giving a
//     cheap hardware spin hint with none of the scheduling overhead of
//     runtime.Gosched. The read-coalescing loop uses it to back off briefly
//     while waiting for more bytes without yielding the P.
//   - runtime.nanotime is the runtime's monotonic clock; it is far cheaper
//     than time.Now (no wall-clock read, no time.Time allocation) and is used
//     to bound the coalescing loop by elapsed time. It is monotonic, so the
//     deadline comparisons are immune to wall-clock jumps.
import _ "unsafe"

// procyield issues the given number of CPU pause cycles via runtime.procyield,
// hinting to the processor that the goroutine is in a short spin-wait.
//
//go:linkname procyield runtime.procyield
func procyield(cycles uint32)

// nanotime returns the runtime's monotonic clock in nanoseconds via
// runtime.nanotime. It is used for cheap, jump-immune deadline checks.
//
//go:linkname nanotime runtime.nanotime
func nanotime() int64
