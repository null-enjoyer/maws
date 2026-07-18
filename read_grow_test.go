package maws

import (
	"bufio"
	"bytes"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// TestGrowReadBufClampsDownOnly checks that a declared (unverified) remaining
// count only ever clamps the doubling growth DOWN to the true final size, never
// raises it: a huge declared remainder must not enlarge the allocation past what
// doubling delivered bytes would use
func TestGrowReadBufClampsDownOnly(t *testing.T) {
	cases := []struct {
		name           string
		len, capacity  int
		knownRemaining int64
		wantCap        int
	}{
		// Huge declared remainder, little delivered: growth stays at doubling, not
		// the declared length (the memory-pinning amplification this guards)
		{"huge-declared-small-buf", 512, 512, 32 << 20, 1024},
		{"huge-declared-64k-buf", 64 << 10, 64 << 10, 32 << 20, 128 << 10},
		// Declared remainder below the doubling target clamps down to the exact
		// final size plus the one spare EOF byte
		{"small-declared-clamps-down", 4096, 4096, 100, 4096 + 100 + 1},
		// No declared remainder: speculative doubling, floored at 512
		{"speculative-doubling", 4096, 4096, 0, 8192},
		{"floor-512-from-zero", 0, 0, 0, 512},
		{"floor-512-tiny", 0, 100, 0, 512},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, tc.len, tc.capacity)
			grown := growReadBuf(buf, tc.knownRemaining)
			if cap(grown) != tc.wantCap {
				t.Errorf("cap = %d, want %d", cap(grown), tc.wantCap)
			}
			if len(grown) != tc.len {
				t.Errorf("len = %d, want %d", len(grown), tc.len)
			}
		})
	}
}

// declaredLenFrame builds one masked, FIN data frame whose header ANNOUNCES
// declared bytes but whose body carries only delivered bytes, mimicking a peer
// that advertises a huge frame yet sends little before stalling
func declaredLenFrame(declared int64, delivered int) []byte {
	h := frame.Header{FIN: true, Opcode: frame.OpBinary, Length: declared, Masked: true, MaskKey: testMaskKey}
	var hb [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hb[:], h)
	if err != nil {
		panic(err)
	}
	body := makePayload(delivered)
	frame.Mask(testMaskKey, 0, body)
	out := append([]byte(nil), hb[:n]...)
	return append(out, body...)
}

// TestReadMessageNoAmplificationFromDeclaredLength is the memory-pinning
// regression: a frame that announces the read limit (32 MiB) but delivers only a
// small payload before EOF must not make ReadMessage allocate near the declared
// length. The returned buffer's capacity must stay proportional to bytes actually
// delivered
func TestReadMessageNoAmplificationFromDeclaredLength(t *testing.T) {
	const declared = defaultMaxMessageSize // exactly the read limit, so it is accepted
	const delivered = 200 << 10
	stream := declaredLenFrame(declared, delivered)
	c := newConn(nopConn{}, bufio.NewReaderSize(bytes.NewReader(stream), benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
	})

	mt, buf, err := c.ReadMessage()
	// The peer stalls mid-frame, so the read terminates with an unexpected EOF
	if err != errUnexpectedEOF {
		t.Fatalf("ReadMessage err = %v, want errUnexpectedEOF", err)
	}
	if mt != Binary {
		t.Fatalf("mt = %v, want Binary", mt)
	}
	if len(buf) != delivered {
		t.Fatalf("delivered %d bytes, want %d", len(buf), delivered)
	}
	// Doubling from delivered bytes lands well under a small multiple of them; the
	// pre-fix code jumped to declared+1 (~32 MiB, ~160x delivered) on the first grow
	if cap(buf) > 4*delivered {
		t.Errorf("cap(buf) = %d, want <= %d (declared length must not amplify the allocation)", cap(buf), 4*delivered)
	}
}

// TestReadMessageLargeFinalFrameReassembles proves the clamp-down does not break
// the honest case: a genuinely large, fully delivered single final frame still
// reassembles exactly
func TestReadMessageLargeFinalFrameReassembles(t *testing.T) {
	const size = 512 << 10
	payload := makePayload(size)
	stream := frameBytes(true, frame.OpBinary, true, payload)
	c := newReadConn(stream)

	mt, buf, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage err = %v", err)
	}
	if mt != Binary {
		t.Fatalf("mt = %v, want Binary", mt)
	}
	if !bytes.Equal(buf, payload) {
		t.Fatalf("payload mismatch: got %d bytes", len(buf))
	}
}
