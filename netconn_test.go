package maws

import (
	"bufio"
	"testing"
)

// TestNetConnUnwrapsPrefixConn verifies NetConn returns the real transport when
// c.conn is a prefixConn (Upgrader.ReadBufferSize>0 with pipelined bytes), while
// c.conn itself stays the prefixConn so the framing reader still sees the prefix
func TestNetConnUnwrapsPrefixConn(t *testing.T) {
	underlying := nopConn{}
	pc := &prefixConn{Conn: underlying, prefix: []byte{0x81, 0x00}}
	c := newConn(pc, bufio.NewReader(pc), true, connOpts{maxMessageSize: defaultMaxMessageSize})

	got := c.NetConn()
	if _, isPrefix := got.(*prefixConn); isPrefix {
		t.Fatalf("NetConn returned *prefixConn, want underlying transport")
	}
	if got != pc.Conn {
		t.Fatalf("NetConn = %T, want the wrapped transport", got)
	}
	if _, ok := c.conn.(*prefixConn); !ok {
		t.Fatalf("c.conn = %T, want *prefixConn (read path must keep the prefix)", c.conn)
	}
}

// TestNetConnWithoutPrefix verifies NetConn returns c.conn unchanged when no
// prefixConn wrapper is in play
func TestNetConnWithoutPrefix(t *testing.T) {
	underlying := nopConn{}
	c := newConn(underlying, bufio.NewReader(underlying), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	if got := c.NetConn(); got != c.conn {
		t.Fatalf("NetConn = %v, want c.conn %v", got, c.conn)
	}
}
