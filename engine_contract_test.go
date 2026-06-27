package maws

import (
	"bytes"
	"errors"
	"testing"
)

func newEngineStyleConn() *Conn {
	tr := &replayConn{rd: bytes.NewReader(nil)}
	return newConn(tr, nil, true, connOpts{maxMessageSize: defaultMaxMessageSize})
}

// TestEngineConnReadMessageFailsLoud pins the engine-mode Conn write-only contract:
// a Conn built without a bufio.Reader (reads are owned by the Engine, not the Conn)
// must reject ReadMessage with errEngineRead rather than panicking on the nil reader.
// The failure has to be a clean, identifiable error so that misuse surfaces loudly
// instead of crashing the connection.
func TestEngineConnReadMessageFailsLoud(t *testing.T) {
	c := newEngineStyleConn()
	if _, _, err := c.ReadMessage(); !errors.Is(err, errEngineRead) {
		t.Fatalf("ReadMessage on engine Conn = %v, want errEngineRead (must not panic)", err)
	}
}

// TestEngineConnNextReaderFailsLoud pins the same engine-mode write-only contract for
// the streaming entry point: NextReader on a Conn without a bufio.Reader must return
// errEngineRead rather than panicking, so that reading from a Conn the Engine owns
// fails loudly and identifiably.
func TestEngineConnNextReaderFailsLoud(t *testing.T) {
	c := newEngineStyleConn()
	if _, _, err := c.NextReader(); !errors.Is(err, errEngineRead) {
		t.Fatalf("NextReader on engine Conn = %v, want errEngineRead (must not panic)", err)
	}
}
