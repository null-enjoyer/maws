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
