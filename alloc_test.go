package maws

import (
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

func assertAllocs(t *testing.T, name string, want float64, f func()) {
	t.Helper()
	got := testing.AllocsPerRun(200, f)
	if got > want {
		t.Errorf("%s: %.2f allocs/op, want <= %.0f (a new allocation regressed the hot path)", name, got, want)
	}
}

// TestWriteMessageAllocs pins WriteMessage to zero heap allocations per call across
// a range of payload sizes. The write path reuses pooled buffers and masks/frames in
// place; a regression that introduces even one allocation per message would multiply
// across every send and is treated as a correctness failure of the hot path.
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

// TestReadPathAllocs pins NextReader plus a full drain of the message to at most one
// allocation per message across payload sizes. Reads stream into a caller-supplied
// scratch buffer, so the steady-state read path must not allocate per frame or per
// Read; the single permitted allocation budgets the reader object itself.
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

// TestCopyEchoAllocs pins the echo shape io.Copy(NextWriter, NextReader) to at
// most two allocations per message: the reader and writer handles. io.Copy
// dispatches to messageReader.WriteTo, so the 32 KiB copy buffer stdlib would
// otherwise allocate (and zero) per message must never reappear.
func TestCopyEchoAllocs(t *testing.T) {
	for _, size := range []int{64, 1024, 16384, 262144} {
		stream := frameBytes(true, frame.OpBinary, true, makePayload(size))
		c := newReadConn(stream)
		assertAllocs(t, "Copy(NextWriter,NextReader)/"+itoa(size), 2, func() {
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			w, err := c.NextWriter(Binary)
			if err != nil {
				t.Fatal(err)
			}
			n, err := io.Copy(w, r)
			if err != nil {
				t.Fatal(err)
			}
			if n != int64(size) {
				t.Fatalf("copied %d bytes, want %d", n, size)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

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
