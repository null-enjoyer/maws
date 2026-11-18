package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	"github.com/null-enjoyer/maws/internal/frame"
)

func TestReadMessageIntoExactBoundary(t *testing.T) {
	payload := bytes.Repeat([]byte{0xe2, 0x82, 0xac}, 1024)
	cases := []struct {
		name string
		wire []byte
	}{
		{"final", frameBytes(true, frame.OpText, true, payload)},
		{"empty-final", cat(
			frameBytes(false, frame.OpText, true, payload),
			frameBytes(false, frame.OpContinuation, true, nil),
			frameBytes(true, frame.OpPing, true, []byte("ping")),
			frameBytes(true, frame.OpContinuation, true, nil),
		)},
		{"nonempty-continuation", cat(
			frameBytes(false, frame.OpText, true, payload[:1024]),
			frameBytes(true, frame.OpPing, true, []byte("ping")),
			frameBytes(true, frame.OpContinuation, true, payload[1024:]),
		)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, capacity := range []int{1024, len(payload)} {
				// Separate transport reads split both headers and payload
				var reads []io.Reader
				for off := 0; off < len(tc.wire); off += 17 {
					reads = append(reads, bytes.NewReader(tc.wire[off:min(off+17, len(tc.wire))]))
				}
				c := newConn(nopConn{}, bufio.NewReader(io.MultiReader(reads...)), true, connOpts{maxMessageSize: defaultMaxMessageSize})
				buf := make([]byte, capacity)
				mt, got, err := c.ReadMessageInto(buf)
				if err != nil || mt != Text || !bytes.Equal(got, payload) {
					t.Fatalf("capacity %d: got (%v, %d bytes, %v)", capacity, mt, len(got), err)
				}
				if capacity == len(payload) && backingPtr(got) != backingPtr(buf) {
					t.Fatal("exact-capacity backing array replaced")
				}
			}
		})
	}
}

func TestReadMessageEmptyBoundary(t *testing.T) {
	for _, buf := range [][]byte{nil, {}, make([]byte, 9)} {
		c := newReadConn(frameBytes(true, frame.OpBinary, true, nil))
		mt, got, err := c.ReadMessageInto(buf)
		if err != nil || mt != Binary || got == nil || len(got) != 0 {
			t.Fatalf("got (%v, %v, %v)", mt, got, err)
		}
		if cap(got) != cap(buf) || backingPtr(got) != backingPtr(buf) {
			t.Fatalf("empty message changed capacity from %d to %d", cap(buf), cap(got))
		}
	}
}

func TestReadMessageFullBoundaryErrors(t *testing.T) {
	payload := []byte("abcd")
	cases := []struct {
		name string
		wire []byte
		want error
	}{
		{"incomplete-utf8", frameBytes(true, frame.OpText, true, []byte{'a', 'b', 'c', 0xe2}), errInvalidUTF8},
		{"incomplete-utf8-empty-final", cat(
			frameBytes(false, frame.OpText, true, []byte{'a', 'b', 'c', 0xe2}),
			frameBytes(true, frame.OpContinuation, true, nil),
		), errInvalidUTF8},
		{"missing-continuation", frameBytes(false, frame.OpBinary, true, payload), errUnexpectedEOF},
		{"truncated-body", declaredLenFrame(5, 4), errUnexpectedEOF},
		{"continuation-limit", cat(
			frameBytes(false, frame.OpBinary, true, payload),
			frameBytes(true, frame.OpContinuation, true, []byte("e")),
		), errReadLimit},
		{"fragmented-control", cat(
			frameBytes(false, frame.OpBinary, true, payload),
			df{fin: false, opcode: byte(frame.OpPing), masked: true}.bytes(),
		), &protocolError{msg: "fragmented control frame"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limit := int64(defaultMaxMessageSize)
			if tc.name == "continuation-limit" {
				limit = 4
			}
			c := newConn(nopConn{}, bufio.NewReader(bytes.NewReader(tc.wire)), true, connOpts{maxMessageSize: limit})
			buf := make([]byte, 4)
			_, got, err := c.ReadMessageInto(buf)
			if err == nil || err.Error() != tc.want.Error() || len(got) != 4 {
				t.Fatalf("got (%d bytes, %v), want (4 bytes, %v)", len(got), err, tc.want)
			}
			if tc.name != "truncated-body" && backingPtr(got) != backingPtr(buf) {
				t.Fatal("boundary error replaced backing array")
			}
			if _, _, again := c.ReadMessage(); again != err {
				t.Fatalf("later read = %v, want latched %v", again, err)
			}
		})
	}
}

func TestReadMessageFullBoundaryTimeout(t *testing.T) {
	wire := frameBytes(false, frame.OpBinary, true, []byte("abcd"))
	r := iotest.TimeoutReader(bytes.NewReader(wire))
	c := newConn(nopConn{}, bufio.NewReader(r), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	buf := make([]byte, 4)
	_, got, err := c.ReadMessageInto(buf)
	if !errors.Is(err, iotest.ErrTimeout) || !bytes.Equal(got, []byte("abcd")) {
		t.Fatalf("got (%q, %v), want partial payload and timeout", got, err)
	}
	if backingPtr(got) != backingPtr(buf) {
		t.Fatal("boundary timeout replaced backing array")
	}
	if _, _, again := c.ReadMessage(); again != err {
		t.Fatalf("later read = %v, want latched %v", again, err)
	}
}
