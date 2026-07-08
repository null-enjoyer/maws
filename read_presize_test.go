package maws

import (
	"bufio"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// fragmentedStream builds one data message of total bytes split into continuation
// frames of at most chunk bytes each (FIN only on the last), so the first frame
// announces only its own length, not the full message.
func fragmentedStream(total, chunk int) []byte {
	payload := makePayload(total)
	var out []byte
	for off := 0; off < total; off += chunk {
		end := off + chunk
		if end > total {
			end = total
		}
		op := frame.OpContinuation
		if off == 0 {
			op = frame.OpBinary
		}
		out = append(out, frameBytes(end == total, op, true, payload[off:end])...)
	}
	return out
}

// newReadConnLimit is newReadConn with a settable per-message read limit
// (limit <= 0 leaves the conn unlimited).
func newReadConnLimit(frameStream []byte, limit int64) *Conn {
	lr := &loopReader{data: frameStream}
	return newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: limit,
	})
}

// TestReadMessagePresizeCollapsesAllocs: identical fragmented large messages must,
// after warmup, presize the result buffer in one allocation from the learned peak
// hint (~2 allocs/op) instead of climbing the growReadBuf doubling ladder.
func TestReadMessagePresizeCollapsesAllocs(t *testing.T) {
	const total, chunk = 256 << 10, 4 << 10
	c := newReadConnLimit(fragmentedStream(total, chunk), defaultMaxMessageSize)

	got := testing.AllocsPerRun(50, func() {
		mt, buf, err := c.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if mt != Binary || len(buf) != total {
			t.Fatalf("ReadMessage = (%v, %d bytes), want (Binary, %d)", mt, len(buf), total)
		}
	})
	if got > 2 {
		t.Errorf("ReadMessage fragmented 256KiB: %.2f allocs/op after warmup, want <= 2 (presize from hint should avoid the growReadBuf ladder)", got)
	}
}

// TestReadMessagePresizeNoRealloc: on the 2nd+ identical message the returned
// slice's capacity is exactly the learned size plus the one spare EOF byte, proving
// the single presize allocation served the whole message with no growReadBuf realloc.
func TestReadMessagePresizeNoRealloc(t *testing.T) {
	const total, chunk = 256 << 10, 4 << 10
	c := newReadConnLimit(fragmentedStream(total, chunk), defaultMaxMessageSize)

	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	if c.readPeakHint != total {
		t.Fatalf("readPeakHint = %d after first message, want %d", c.readPeakHint, total)
	}
	_, buf, err := c.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if cap(buf) != total+1 {
		t.Errorf("cap(buf) = %d on steady-state message, want %d (presize+1 spare, i.e. no reallocation)", cap(buf), total+1)
	}
}

// TestReadMessageUnlimitedIgnoresHint: with no read limit the peak hint must NOT
// presize, so the fragmented message that collapses to ~2 allocs on a limited conn
// still climbs the doubling ladder here.
func TestReadMessageUnlimitedIgnoresHint(t *testing.T) {
	const total, chunk = 256 << 10, 4 << 10
	c := newReadConnLimit(fragmentedStream(total, chunk), 0)

	got := testing.AllocsPerRun(50, func() {
		_, buf, err := c.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if len(buf) != total {
			t.Fatalf("len(buf) = %d, want %d", len(buf), total)
		}
	})
	if got < 4 {
		t.Errorf("unlimited conn: %.2f allocs/op, want >= 4 (hint must be ignored without a read limit, so the doubling ladder still runs)", got)
	}
}

// TestReadMessagePresizeBoundedByReadLimit: the hint presize is clamped to
// readLimit, so even after delivering messages at the limit the buffer never
// exceeds the ceiling (plus the one spare EOF byte).
func TestReadMessagePresizeBoundedByReadLimit(t *testing.T) {
	const limit = 8 << 10
	c := newReadConnLimit(fragmentedStream(limit, 1<<10), limit)

	for i := 0; i < 3; i++ {
		_, buf, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		// The first message has no hint and climbs the ladder; the bound applies
		// from the second message on.
		if i > 0 && cap(buf) > limit+1 {
			t.Errorf("message %d: cap(buf) = %d, want <= %d (presize must stay within readLimit)", i, cap(buf), limit+1)
		}
	}
	if int64(c.readPeakHint) > limit {
		t.Errorf("readPeakHint = %d, want <= readLimit %d", c.readPeakHint, limit)
	}
}

// TestReadMessageHugeAnnouncedFrameRejected: a peer cannot force a large presize
// by announcing an enormous first frame on a small-limit conn; the parser rejects
// the over-limit frame before ReadMessage allocates.
func TestReadMessageHugeAnnouncedFrameRejected(t *testing.T) {
	const limit = 8 << 10
	stream := frameBytes(true, frame.OpBinary, true, makePayload(64<<10))
	c := newReadConnLimit(stream, limit)

	if _, _, err := c.ReadMessage(); err != errReadLimit {
		t.Fatalf("ReadMessage err = %v, want errReadLimit (over-limit announced frame must be rejected, not presized)", err)
	}
}
