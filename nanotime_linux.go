//go:build linux

package maws

// The blank import of unsafe is required to use //go:linkname, which binds
// nanotime to an unexported runtime symbol. We reach into the runtime because
// runtime.nanotime is the monotonic clock and is far cheaper than time.Now (no
// wall-clock read, no time.Time allocation); the read-drain loop uses it to
// bound its elapsed time. Being monotonic, the deadline comparisons are immune
// to wall-clock jumps.
import _ "unsafe"

// nanotime returns the runtime's monotonic clock in nanoseconds via
// runtime.nanotime. It is used for cheap, jump-immune deadline checks.
//
//go:linkname nanotime runtime.nanotime
func nanotime() int64
