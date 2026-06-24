package ws

// Allocation pins for the steady-state hot paths. These lock in the
// low-allocation claim: the values below were MEASURED with -benchmem (see
// bench_test.go) and are asserted here so a regression that re-introduces a
// per-message allocation fails the test rather than silently degrading.
//
// testing.AllocsPerRun runs the closure once to warm up (priming the size-class
// buffer pool) and then averages the allocation count over many runs, so what
// these assert is the STEADY-STATE floor, not the cold first call.

import (
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

// assertAllocs runs f the standard number of times and fails if the averaged
// allocation count exceeds want. It is "<= want" rather than "== want" because
// AllocsPerRun returns a float average; a clean run lands exactly on the
// integer, and only a regression pushes it above.
func assertAllocs(t *testing.T, name string, want float64, f func()) {
	t.Helper()
	got := testing.AllocsPerRun(200, f)
	if got > want {
		t.Errorf("%s: %.2f allocs/op, want <= %.0f (a new allocation regressed the hot path)", name, got, want)
	}
}

// TestWriteMessageAllocs pins the server write path at ZERO steady-state
// allocations. WriteMessage frames the whole message through a single
// power-of-two size-class buffer borrowed from internal/pool and returned with
// defer pool.Put, so after warm-up no allocation occurs for any size that fits
// a pooled class (<= 1 MiB). A server never masks, so there is no per-frame
// key/copy allocation either.
func TestWriteMessageAllocs(t *testing.T) {
	for _, size := range []int{64, 1024, 16384, 262144} {
		c := newWriteConn(false)
		data := makePayload(size)
		assertAllocs(t, "WriteMessage/"+itoa(size), 0, func() {
			if err := c.WriteMessage(Text, data); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestReadPathAllocs pins the streaming read hot path (NextReader + full drain)
// at ONE steady-state allocation. That single allocation is the per-message
// *messageReader handle returned by NextReader: it is a deliberate 16-byte
// escape (c pointer + generation) that makes a retained stale reader read
// io.EOF instead of aliasing the next message. The heavy reader state
// (mask cursor, frame remaining, UTF-8 validator) is conn-owned and reused, and
// the payload is unmasked in place, so the drain itself allocates nothing.
func TestReadPathAllocs(t *testing.T) {
	scratch := make([]byte, 32<<10)
	drain := func(c *Conn) func() {
		return func() {
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			for {
				_, rerr := r.Read(scratch)
				if rerr == io.EOF {
					return
				}
				if rerr != nil {
					t.Fatal(rerr)
				}
			}
		}
	}
	for _, size := range []int{64, 1024, 16384, 262144} {
		stream := frameBytes(true, frame.OpBinary, true, makePayload(size))
		c := newReadConn(stream)
		assertAllocs(t, "NextReader+drain/"+itoa(size), 1, drain(c))
	}
}

// itoa is a tiny stdlib-free int formatter for sub-test labels (avoids dragging
// strconv into this file's import set just for names).
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
