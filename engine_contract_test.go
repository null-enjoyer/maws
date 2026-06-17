package ws

// Tests for the Engine-delivered Conn contract that the audit hardened: a Conn
// the Engine builds with a nil reader is WRITE-ONLY, and the read methods must
// FAIL LOUD with errEngineRead rather than dereferencing the nil reader and
// panicking (audit H2). This mirrors how engine_linux.go constructs the Conn
// (newConn(enc, nil, ...)), so it holds on every platform.

import (
	"bytes"
	"errors"
	"testing"
)

// newEngineStyleConn builds a Conn the way the Engine does: a write-only shim for
// the transport and a nil bufio.Reader (the Engine drives reads through its own
// parser, so the Conn never reads).
func newEngineStyleConn() *Conn {
	tr := &replayConn{rd: bytes.NewReader(nil)}
	return newConn(tr, nil, true, connOpts{maxMessageSize: defaultMaxMessageSize})
}

func TestEngineConnReadMessageFailsLoud(t *testing.T) {
	c := newEngineStyleConn()
	if _, _, err := c.ReadMessage(); !errors.Is(err, errEngineRead) {
		t.Fatalf("ReadMessage on engine Conn = %v, want errEngineRead (must not panic)", err)
	}
}

func TestEngineConnNextReaderFailsLoud(t *testing.T) {
	c := newEngineStyleConn()
	if _, _, err := c.NextReader(); !errors.Is(err, errEngineRead) {
		t.Fatalf("NextReader on engine Conn = %v, want errEngineRead (must not panic)", err)
	}
}
