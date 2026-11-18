package maws

import (
	"bufio"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// fragmentedStream splits one data message into continuation frames of at most chunk bytes (FIN only on the last), so the first frame announces only its own length, not the whole message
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

// newReadConnLimit is newReadConn with a settable per-message read limit (limit <= 0 leaves it unlimited)
func newReadConnLimit(frameStream []byte, limit int64) *Conn {
	lr := &loopReader{data: frameStream}
	return newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: limit,
	})
}

// TestReadMessagePresizeCollapsesAllocs: after warmup, identical fragmented messages presize the result in one alloc from the learned peak hint (~2 allocs/op) instead of climbing the growReadBuf doubling ladder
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

// TestReadMessagePresizeNoRealloc: on the 2nd+ identical message capacity is exactly the learned size, proving one presize alloc served the whole message with no growReadBuf realloc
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
	if cap(buf) != total {
		t.Errorf("cap(buf) = %d on steady-state message, want %d (presize without reallocation)", cap(buf), total)
	}
}

// TestReadMessageUnlimitedIgnoresHint: with no read limit the peak hint must not presize, so the fragmented message still climbs the doubling ladder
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

// TestReadMessagePresizeBoundedByReadLimit: the hint presize is clamped to readLimit, so the buffer never exceeds the ceiling
func TestReadMessagePresizeBoundedByReadLimit(t *testing.T) {
	const limit = 8 << 10
	c := newReadConnLimit(fragmentedStream(limit, 1<<10), limit)

	for i := 0; i < 3; i++ {
		_, buf, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		// The first message has no hint and climbs the ladder - the bound applies from the second message on
		if i > 0 && cap(buf) > limit {
			t.Errorf("message %d: cap(buf) = %d, want <= %d (presize must stay within readLimit)", i, cap(buf), limit)
		}
	}
	if int64(c.readPeakHint) > limit {
		t.Errorf("readPeakHint = %d, want <= readLimit %d", c.readPeakHint, limit)
	}
}

// TestReadMessageHugeAnnouncedFrameRejected: a peer cannot force a large presize by announcing an enormous first frame - the parser rejects the over-limit frame before ReadMessage allocates
func TestReadMessageHugeAnnouncedFrameRejected(t *testing.T) {
	const limit = 8 << 10
	stream := frameBytes(true, frame.OpBinary, true, makePayload(64<<10))
	c := newReadConnLimit(stream, limit)

	if _, _, err := c.ReadMessage(); err != errReadLimit {
		t.Fatalf("ReadMessage err = %v, want errReadLimit (over-limit announced frame must be rejected, not presized)", err)
	}
}

func TestReadMessagePresizeChangedLimit(t *testing.T) {
	for _, limit := range []int64{0, 128, 1024} {
		t.Run(itoa(int(limit)), func(t *testing.T) {
			stream := append(fragmentedStream(256<<10, 4<<10), fragmentedStream(64, 32)...)
			c := newReadConnLimit(stream, defaultMaxMessageSize)
			if _, _, err := c.ReadMessage(); err != nil {
				t.Fatal(err)
			}
			c.SetReadLimit(limit)
			_, got, err := c.ReadMessage()
			if err != nil || len(got) != 64 {
				t.Fatalf("got (%d bytes, %v)", len(got), err)
			}
			if limit > 0 && int64(cap(got)) > limit {
				t.Fatalf("capacity %d exceeds changed limit %d", cap(got), limit)
			}
			if limit == 0 && cap(got) > 512 {
				t.Fatalf("unlimited read used historical hint: capacity %d", cap(got))
			}
		})
	}
}
