package maws

import (
	"bufio"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

// TestInflateInvalidUTF8ReleasesPooledBuffer checks that invalid text releases
// borrowed inflate storage before the read error becomes terminal
func TestInflateInvalidUTF8ReleasesPooledBuffer(t *testing.T) {
	// A lone 0xff inflates to a single invalid-UTF-8 byte
	comp := deflateBody(t, []byte{0xff})
	stream := df{fin: true, rsv1: true, opcode: byte(frame.OpText), masked: true, payload: comp}.bytes()
	lr := &loopReader{data: stream}
	c := newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	// A mid-tier hint selects pooled storage for the streaming reader
	c.readInflatedHint = pool.MinMid

	_, r, err := c.NextReader()
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(r)
	if !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("reader err = %v, want errInvalidUTF8", err)
	}
	if !errors.Is(c.readErr, errInvalidUTF8) {
		t.Fatalf("terminal read error = %v, want errInvalidUTF8", c.readErr)
	}
	if c.readInflatedRef != nil {
		t.Fatalf("pooled inflate buffer leaked: readInflatedRef still set after fatal UTF-8 error")
	}
}
