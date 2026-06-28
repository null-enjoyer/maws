package maws

import (
	"bufio"
	"bytes"
	"testing"
	"unsafe"
)

// maxLeanConnSize bounds sizeof(Conn). The pull-mode read machinery (~300 bytes)
// lives behind the embedded *connRead pointer, which is nil for Engine-driven
// connections, so a Conn must stay small enough to fall in a compact allocator
// size class. A regression that folds read state back inline would blow past
// this bound and balloon every idle Engine connection's footprint.
const maxLeanConnSize = 512

// TestConnStaysLean pins the lean Conn layout: the struct must remain small and
// the heavy read state must not be allocated for connections the Engine drives.
// This is the structural half of the idle-memory guarantee that the idle
// benchmark measures end to end.
func TestConnStaysLean(t *testing.T) {
	if got := unsafe.Sizeof(Conn{}); got > maxLeanConnSize {
		t.Errorf("sizeof(Conn) = %d, want <= %d (read state must stay behind *connRead, not inline)", got, maxLeanConnSize)
	}

	// An Engine-driven connection (nil bufio.Reader) must not carry the read
	// state at all: connRead stays nil, sparing the cold struct's allocation.
	eng := newConn(nopConn{}, nil, true, connOpts{maxMessageSize: defaultMaxMessageSize})
	if eng.connRead != nil {
		t.Errorf("engine conn: connRead = %p, want nil (Engine reads via the parser, not Conn)", eng.connRead)
	}

	// A pull-mode connection reads through Conn, so it must carry connRead.
	pull := newConn(nopConn{}, bufio.NewReader(bytes.NewReader(nil)), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	if pull.connRead == nil {
		t.Error("pull-mode conn: connRead = nil, want non-nil (the read path needs it)")
	}
}
