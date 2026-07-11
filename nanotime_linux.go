//go:build linux

package maws

import _ "unsafe" // blank import required by the //go:linkname below

// nanotime returns the runtime's monotonic clock in nanoseconds. It is cheaper
// than time.Now (no wall-clock read or time.Time alloc) and jump-immune, used by
// the read-drain loop to bound elapsed time
//
//go:linkname nanotime runtime.nanotime
func nanotime() int64
