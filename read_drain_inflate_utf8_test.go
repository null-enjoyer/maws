package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// serverCloseCode returns the code of the first Close frame the server wrote to
// b, decoding server-side (unmasked) framing
func serverCloseCode(b []byte) (int, bool) {
	for len(b) >= 2 {
		sz := frame.HeaderSize(b[0], b[1])
		if sz > len(b) {
			break
		}
		h, _, err := frame.DecodeHeader(b[:sz])
		if err != nil {
			break
		}
		end := sz + int(h.Length)
		if end > len(b) {
			break
		}
		if h.Opcode == frame.OpClose {
			p := b[sz:end]
			if len(p) < 2 {
				return 0, false
			}
			return int(p[0])<<8 | int(p[1]), true
		}
		b = b[end:]
	}
	return 0, false
}

// compressedTextWire builds a two-frame permessage-deflate TEXT message carrying
// the deflated form of src, split across a leading (rsv1) and a continuation
// frame, then appends a trailing uncompressed text message the caller reaches
// only once the compressed one is fully drained
func compressedTextWire(t *testing.T, src, trailing []byte) []byte {
	t.Helper()
	comp := deflateBody(t, src)
	half := len(comp) / 2
	return cat(
		df{fin: false, rsv1: true, opcode: byte(frame.OpText), masked: true, payload: comp[:half]}.bytes(),
		df{fin: true, opcode: byte(frame.OpContinuation), masked: true, payload: comp[half:]}.bytes(),
		df{fin: true, opcode: byte(frame.OpText), masked: true, payload: trailing}.bytes(),
	)
}

func newDeflateServer(t *testing.T, wire []byte) (*Conn, *replayConn) {
	t.Helper()
	tr := &replayConn{rd: bytes.NewReader(wire)}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{maxMessageSize: 1 << 20, compression: true})
	return c, tr
}

// TestDrainAbandonedCompressedInvalidUTF8 pins beginMessage to inflate and
// UTF-8-validate an abandoned permessage-deflate TEXT message whose decompressed
// bytes are not valid UTF-8. Opening the message and calling NextReader again
// without reading must fail the connection with errInvalidUTF8 / Close(1007),
// matching what a full read of the same message does - not silently raw-discard it
func TestDrainAbandonedCompressedInvalidUTF8(t *testing.T) {
	// A valid ASCII run then a lone 0xff, which is never a valid UTF-8 byte
	invalid := []byte("the quick brown fox jumps over the lazy dog \xff and a good deal more text so it inflates across frames")

	// Baseline: a full read of the message rejects it. The abandon path must match
	t.Run("read-rejects", func(t *testing.T) {
		c, _ := newDeflateServer(t, compressedTextWire(t, invalid, []byte("ok")))
		if _, _, err := c.ReadMessage(); !errors.Is(err, errInvalidUTF8) {
			t.Fatalf("full read: got %v, want errInvalidUTF8", err)
		}
	})

	t.Run("abandon-rejects", func(t *testing.T) {
		c, tr := newDeflateServer(t, compressedTextWire(t, invalid, []byte("ok")))

		mt, _, err := c.NextReader()
		if err != nil {
			t.Fatalf("first NextReader: %v", err)
		}
		if mt != Text {
			t.Fatalf("first NextReader: got mt=%d, want Text", mt)
		}

		// Abandon without reading; the drain must inflate+validate and fail
		_, _, err = c.NextReader()
		if !errors.Is(err, errInvalidUTF8) {
			t.Fatalf("second NextReader: got %v, want errInvalidUTF8", err)
		}
		if !errors.Is(c.readErr, errInvalidUTF8) {
			t.Fatalf("readErr = %v, want errInvalidUTF8 latched", c.readErr)
		}
		if code, ok := serverCloseCode(tr.written.Bytes()); !ok || code != int(StatusInvalidPayload) {
			t.Fatalf("server close code = %d (ok=%v), want %d", code, ok, StatusInvalidPayload)
		}
	})
}

// TestDrainAbandonedCompressedValidUTF8 pins the valid-UTF-8 counterpart: an
// abandoned permessage-deflate TEXT message with valid decompressed content
// drains cleanly, and the trailing message stays reachable
func TestDrainAbandonedCompressedValidUTF8(t *testing.T) {
	valid := []byte("the quick brown fox jumps over the lazy dog, all valid ascii kept long enough to span two frames")
	c, tr := newDeflateServer(t, compressedTextWire(t, valid, []byte("ok")))

	mt, _, err := c.NextReader()
	if err != nil {
		t.Fatalf("first NextReader: %v", err)
	}
	if mt != Text {
		t.Fatalf("first NextReader: got mt=%d, want Text", mt)
	}

	// Abandon without reading; the drain inflates, validates, and discards
	mt2, r2, err := c.NextReader()
	if err != nil {
		t.Fatalf("second NextReader: %v", err)
	}
	if mt2 != Text {
		t.Fatalf("second NextReader: got mt=%d, want Text", mt2)
	}
	got, err := io.ReadAll(r2)
	if err != nil {
		t.Fatalf("read trailing message: %v", err)
	}
	if !bytes.Equal(got, []byte("ok")) {
		t.Fatalf("trailing message = %q, want %q", got, "ok")
	}
	if c.readErr != nil {
		t.Fatalf("readErr = %v, want nil after a clean drain", c.readErr)
	}
	if _, ok := serverCloseCode(tr.written.Bytes()); ok {
		t.Fatalf("unexpected close frame written on a clean drain")
	}
}
