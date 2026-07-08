package maws

import (
	"bufio"
	"bytes"
	"testing"
	"unsafe"
)

// maxLeanConnSize bounds sizeof(Conn): the read machinery must stay behind the
// nil-able *connRead pointer so idle Engine connections keep a small footprint.
const maxLeanConnSize = 512

func TestConnStaysLean(t *testing.T) {
	if got := unsafe.Sizeof(Conn{}); got > maxLeanConnSize {
		t.Errorf("sizeof(Conn) = %d, want <= %d (read state must stay behind *connRead, not inline)", got, maxLeanConnSize)
	}

	// Engine-driven connection (nil reader) must leave connRead nil.
	eng := newConn(nopConn{}, nil, true, connOpts{maxMessageSize: defaultMaxMessageSize})
	if eng.connRead != nil {
		t.Errorf("engine conn: connRead = %p, want nil (Engine reads via the parser, not Conn)", eng.connRead)
	}

	pull := newConn(nopConn{}, bufio.NewReader(bytes.NewReader(nil)), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	if pull.connRead == nil {
		t.Error("pull-mode conn: connRead = nil, want non-nil (the read path needs it)")
	}
}
