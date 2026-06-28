package maws

import (
	"bufio"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// fragmentedStream builds a single data message of total bytes split into
// continuation frames of at most chunk bytes each (FIN only on the last). This
// mirrors the gorilla bench client, which fragments large messages into ~4 KiB
// frames whose first frame announces only its own length, not the full message.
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

// newReadConnLimit is like newReadConn but lets the test set the per-message read
// limit (limit <= 0 disables the limit, leaving the conn "unlimited").
func newReadConnLimit(frameStream []byte, limit int64) *Conn {
	lr := &loopReader{data: frameStream}
	return newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: limit,
	})
}

// TestReadMessagePresizeCollapsesAllocs is the core fix evidence: identical
// fragmented large messages on one conn must, after warmup, presize the result
// buffer in a single allocation from the learned peak-size hint instead of
// climbing the growReadBuf doubling ladder. With a 256 KiB message delivered as
// 4 KiB continuation frames the old path did ~8-9 large-object allocations per
// message (64 KiB -> ... -> 512 KiB); the hint drops that to the buffer plus the
// messageReader (~2 allocs/op).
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

// TestReadMessagePresizeNoRealloc asserts the steady-state buffer is presized so
// no growReadBuf reallocation happens on the 2nd+ identical message: the returned
// slice's capacity is exactly the learned size plus the one spare EOF byte, which
// is only possible if the single presize allocation served the whole message.
func TestReadMessagePresizeNoRealloc(t *testing.T) {
	const total, chunk = 256 << 10, 4 << 10
	c := newReadConnLimit(fragmentedStream(total, chunk), defaultMaxMessageSize)

	// First message learns the hint (and climbs the ladder).
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	if c.readPeakHint != total {
		t.Fatalf("readPeakHint = %d after first message, want %d", c.readPeakHint, total)
	}
	// Second message must be served by the single presized allocation: a
	// growReadBuf doubling would have left cap a power-of-two overshoot well
	// above total+1.
	_, buf, err := c.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if cap(buf) != total+1 {
		t.Errorf("cap(buf) = %d on steady-state message, want %d (presize+1 spare, i.e. no reallocation)", cap(buf), total+1)
	}
}

// TestReadMessageUnlimitedIgnoresHint verifies the DoS-safety carve-out: when no
// read limit is configured (readLimit <= 0) the proven peak-size hint must NOT be
// used to presize, so an unlimited conn is never exposed to a large up-front
// allocation. The same fragmented message that collapses to ~2 allocs on a
// limited conn must still climb the doubling ladder here.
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
	// The announced first frame is only chunk bytes, so the unlimited path starts
	// at min(chunk, 64KiB) and doubles up to >= total: several growReadBuf allocs.
	if got < 4 {
		t.Errorf("unlimited conn: %.2f allocs/op, want >= 4 (hint must be ignored without a read limit, so the doubling ladder still runs)", got)
	}
}

// TestReadMessagePresizeBoundedByReadLimit is the DoS-bound test: the presize
// from the hint is clamped to readLimit, so even after a conn has delivered
// messages at its limit the buffer never balloons beyond the configured ceiling
// (plus the one spare EOF byte).
func TestReadMessagePresizeBoundedByReadLimit(t *testing.T) {
	const limit = 8 << 10
	// A message exactly at the limit, fragmented, to drive the hint up to limit.
	c := newReadConnLimit(fragmentedStream(limit, 1<<10), limit)

	for i := 0; i < 3; i++ {
		_, buf, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		// The first message has no hint yet and climbs the doubling ladder; the
		// presize bound applies from the second message on, where it must clamp to
		// readLimit (+1 spare) rather than tracking any larger overshoot.
		if i > 0 && cap(buf) > limit+1 {
			t.Errorf("message %d: cap(buf) = %d, want <= %d (presize must stay within readLimit)", i, cap(buf), limit+1)
		}
	}
	if int64(c.readPeakHint) > limit {
		t.Errorf("readPeakHint = %d, want <= readLimit %d", c.readPeakHint, limit)
	}
}

// TestReadMessageHugeAnnouncedFrameRejected confirms a peer cannot force a large
// presize by announcing an enormous first frame on a small-limit conn: the frame
// parser rejects the over-limit frame before ReadMessage ever allocates, so the
// announced length can never feed the presize beyond readLimit.
func TestReadMessageHugeAnnouncedFrameRejected(t *testing.T) {
	const limit = 8 << 10
	// A single frame announcing far more than the limit.
	stream := frameBytes(true, frame.OpBinary, true, makePayload(64<<10))
	c := newReadConnLimit(stream, limit)

	if _, _, err := c.ReadMessage(); err != errReadLimit {
		t.Fatalf("ReadMessage err = %v, want errReadLimit (over-limit announced frame must be rejected, not presized)", err)
	}
}
