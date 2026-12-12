package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// TestDrainAbandonedCompressedMessageAtLimit pins beginMessage to drain an abandoned multi-frame deflate message under its independent wire budget, so an at-limit incompressible message a plain read accepts is not spuriously rejected with errReadLimit/1009
func TestDrainAbandonedCompressedMessageAtLimit(t *testing.T) {
	const limit = 100 << 10
	src := incompressible(limit)

	comp := deflateBody(t, src)
	// The wire size must exceed the decoded limit while remaining within the compressed-input budget
	if int64(len(comp)) <= limit {
		t.Fatalf("payload compressed to %d <= limit %d; test would not exercise the wire-size bound", len(comp), limit)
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

	// Abandoning the reader drains the message - it must not be rejected on wire size, the drain applies the independent wire budget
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

func TestAbandonedMessageErrorsAreTerminal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		op       frame.Opcode
		payload  []byte
		truncate bool
		want     error
	}{
		{"invalid text", frame.OpText, []byte{0xff}, false, errInvalidUTF8},
		{"incomplete rune", frame.OpText, []byte{0xe2, 0x82}, false, errInvalidUTF8},
		{"truncated text", frame.OpText, []byte("partial"), true, errUnexpectedEOF},
		{"truncated binary", frame.OpBinary, []byte("partial"), true, errUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := df{fin: true, masked: true, opcode: byte(tc.op), payload: tc.payload}.bytes()
			if tc.truncate {
				wire = wire[:len(wire)-1]
			}
			tr := &replayConn{rd: bytes.NewReader(wire)}
			c := newConn(tr, bufio.NewReader(tr), true, connOpts{})
			if _, _, err := c.NextReader(); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, _, err := c.ReadMessage(); !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
			}
		})
	}
}

func TestReadTruncatedFrameIsTerminal(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		{"extended length", []byte{0x82, 0xfe, 1}},
		{"ping payload", []byte{0x89, 0x81, 1, 2, 3, 4}},
		{"small binary", []byte{0x82, 0x81, 1, 2, 3, 4}},
		{"large binary", []byte{0x82, 0xfe, 0xff, 0xff, 1, 2, 3, 4}},
		{"compressed", []byte{0xc2, 0x82, 1, 2, 3, 4, 0}},
		{"missing continuation", df{masked: true, opcode: 2, payload: []byte("x")}.bytes()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := &replayConn{rd: bytes.NewReader(tc.wire)}
			c := newConn(tr, bufio.NewReader(tr), true, connOpts{compression: true})
			_, r, err := c.NextReader()
			if err == nil {
				_, err = io.Copy(io.Discard, r)
				if _, again := io.Copy(io.Discard, r); !errors.Is(again, errUnexpectedEOF) {
					t.Errorf("retry copy: %v", again)
				}
				if _, again := r.Read(make([]byte, 1)); !errors.Is(again, errUnexpectedEOF) {
					t.Errorf("retry read: %v", again)
				}
			}
			if !errors.Is(err, errUnexpectedEOF) {
				t.Fatalf("first read: %v", err)
			}
			if _, _, err := c.ReadMessage(); !errors.Is(err, errUnexpectedEOF) {
				t.Fatalf("next message: %v", err)
			}
		})
	}
}
