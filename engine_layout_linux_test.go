//go:build linux

package maws

import (
	"testing"
	"unsafe"
)

// maxEngineConnSize bounds sizeof(engineConn): shared handlers/limits live on
// the Engine, the write shim is folded in, and parser/Conn are lazy. Re-adding a
// per-conn copy would push past this bound and regress idle memory at scale.
const maxEngineConnSize = 160

// TestEngineConnStaysLean pins the lean engineConn layout.
func TestEngineConnStaysLean(t *testing.T) {
	if got := unsafe.Sizeof(engineConn{}); got > maxEngineConnSize {
		t.Errorf("sizeof(engineConn) = %d, want <= %d (shared handlers/limit belong on the Engine, not per conn)", got, maxEngineConnSize)
	}
}
