//go:build linux

package maws

import (
	"testing"
	"unsafe"
)

// maxEngineConnSize bounds per-connection idle storage: handlers and limits live
// on the Engine, write state is inline, and parser/Conn are allocated on demand
const maxEngineConnSize = 160

// TestEngineConnStaysLean pins the lean engineConn layout
func TestEngineConnStaysLean(t *testing.T) {
	if got := unsafe.Sizeof(engineConn{}); got > maxEngineConnSize {
		t.Errorf("sizeof(engineConn) = %d, want <= %d (shared handlers/limit belong on the Engine, not per conn)", got, maxEngineConnSize)
	}
}
