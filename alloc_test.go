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
