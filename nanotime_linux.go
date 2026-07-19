//go:build linux

package maws

import _ "unsafe" // blank import required by the //go:linkname below

// nanotime returns the runtime's monotonic clock in nanoseconds, cheaper than
// time.Now (no alloc, jump-immune), used to bound elapsed time in the read loop
//
//go:linkname nanotime runtime.nanotime
func nanotime() int64
