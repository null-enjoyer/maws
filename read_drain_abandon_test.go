package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// TestDrainAbandonedCompressedMessageAtLimit pins beginMessage to drain an
// abandoned multi-frame permessage-deflate message under the same wire-size bound
// the normal read path uses. The message is incompressible with a decompressed
// size at the read limit, so its compressed wire size runs a few bytes over the
// limit but stays within deflateWireBound. Abandoning its reader and calling
// NextReader again must not spuriously reject it with errReadLimit/1009 just
// because the drain advances the continuation frame - the same bytes a plain read
// accepts
func TestDrainAbandonedCompressedMessageAtLimit(t *testing.T) {
	const limit = 100 << 10
	src := incompressible(limit)

	comp := deflateBody(t, src)
	// The bug only surfaces when the compressed wire size exceeds the plain limit
	// yet stays within the deflate wire bound - i.e. an at-limit incompressible
	// message a normal read would accept
	if int64(len(comp)) <= limit {
		t.Fatalf("payload compressed to %d <= limit %d; test would not exercise the wire-size bound", len(comp), limit)
	}
	if int64(len(comp)) > deflateWireBound(limit) {
		t.Fatalf("compressed size %d exceeds deflateWireBound %d; bound too tight", len(comp), deflateWireBound(limit))
	}

	half := len(comp) / 2
	wire := cat(
		// Abandoned compressed message, split across a leading + continuation frame
		df{fin: false, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp[:half]}.bytes(),
		df{fin: true, opcode: byte(frame.OpContinuation), masked: true, payload: comp[half:]}.bytes(),
		// A trailing message the caller reaches only if the drain accepts the frames
		df{fin: true, opcode: byte(frame.OpBinary), masked: true, payload: []byte("ok")}.bytes(),
	)

	tr := &replayConn{rd: bytes.NewReader(wire)}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{maxMessageSize: limit, compression: true})

	// Open the compressed message but do not read it
	mt, _, err := c.NextReader()
	if err != nil {
		t.Fatalf("first NextReader: %v", err)
	}
	if mt != Binary {
		t.Fatalf("first NextReader: got mt=%d, want Binary", mt)
	}

	// Abandoning the reader drains the compressed message. It must not be rejected
	// on wire size - the drain bounds its continuation by deflateWireBound
	mt2, r2, err := c.NextReader()
	if errors.Is(err, errReadLimit) {
		t.Fatalf("second NextReader: abandoned compressed message spuriously rejected with errReadLimit")
	}
	if err != nil {
		t.Fatalf("second NextReader: %v", err)
	}
	if errors.Is(c.readErr, errReadLimit) {
		t.Fatalf("connection torn down with errReadLimit after draining the abandoned message")
	}
	if mt2 != Binary {
		t.Fatalf("second NextReader: got mt=%d, want Binary", mt2)
	}
	got, err := io.ReadAll(r2)
	if err != nil {
		t.Fatalf("read trailing message: %v", err)
	}
	if !bytes.Equal(got, []byte("ok")) {
		t.Fatalf("trailing message = %q, want %q", got, "ok")
	}
}
