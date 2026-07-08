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

// TestEngineConnReadMessageFailsLoud: an engine-mode Conn (no bufio.Reader) must
// reject ReadMessage with errEngineRead, not panic on the nil reader.
func TestEngineConnReadMessageFailsLoud(t *testing.T) {
	c := newEngineStyleConn()
	if _, _, err := c.ReadMessage(); !errors.Is(err, errEngineRead) {
		t.Fatalf("ReadMessage on engine Conn = %v, want errEngineRead (must not panic)", err)
	}
}

// TestEngineConnNextReaderFailsLoud: NextReader on an engine-mode Conn (no
// bufio.Reader) must return errEngineRead, not panic.
func TestEngineConnNextReaderFailsLoud(t *testing.T) {
	c := newEngineStyleConn()
	if _, _, err := c.NextReader(); !errors.Is(err, errEngineRead) {
		t.Fatalf("NextReader on engine Conn = %v, want errEngineRead (must not panic)", err)
	}
}
