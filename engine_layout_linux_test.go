//go:build linux

package maws

import (
	"testing"
	"unsafe"
)

// maxEngineConnSize bounds sizeof(engineConn). The per-message handler, the
// open/close handlers and the write-queue limit are identical across all
// connections and are read from the Engine at dispatch rather than copied per
// conn; the net.Conn write shim is folded into engineConn itself rather than a
// separate allocation; the proto.Parser and public Conn wrapper are built
// lazily (ensureParser/connOf), holding only the two negotiated per-conn
// inputs (subprotocol, deflate), which fill the struct to exactly this bound.
// Re-adding any of those per-conn copies would push the struct past this bound
// and regress idle memory at scale.
const maxEngineConnSize = 160

// TestEngineConnStaysLean pins the lean engineConn layout produced by hoisting
// the shared handler/limit fields onto the Engine and folding the write shim in.
func TestEngineConnStaysLean(t *testing.T) {
	if got := unsafe.Sizeof(engineConn{}); got > maxEngineConnSize {
		t.Errorf("sizeof(engineConn) = %d, want <= %d (shared handlers/limit belong on the Engine, not per conn)", got, maxEngineConnSize)
	}
}
