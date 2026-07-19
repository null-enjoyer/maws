package maws

import (
	"bufio"
	"errors"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

// TestInflateInvalidUTF8ReleasesPooledBuffer asserts the pooled inflate buffer is returned when inflated bytes fail UTF-8, since the fatal path latches c.readErr and returns before releaseInflated
func TestInflateInvalidUTF8ReleasesPooledBuffer(t *testing.T) {
	// A lone 0xff inflates to a single invalid-UTF-8 byte
	comp := deflateBody(t, []byte{0xff})
	stream := df{fin: true, rsv1: true, opcode: byte(frame.OpText), masked: true, payload: comp}.bytes()
	lr := &loopReader{data: stream}
	c := newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	// Force the pooled-buffer path: a mid-tier hint makes decompress borrow c.readInflatedRef, which the fatal path must return
	c.readInflatedHint = pool.MinMid

	_, _, err := c.ReadMessage()
	if !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("ReadMessage err = %v, want errInvalidUTF8", err)
	}
	if c.readInflatedRef != nil {
		t.Fatalf("pooled inflate buffer leaked: readInflatedRef still set after fatal UTF-8 error")
	}
}
