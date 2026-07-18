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
// payload sizes: the write path reuses pooled buffers and masks/frames in place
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

// TestWriteMessageDeflateAllocs pins the compressed WriteMessage path to zero heap
// allocations per call. The deflate scratch is inline for small payloads and a
// pooled mid buffer for large ones, so a warm connection frames and deflates in
// place. Both a compressible corpus (deflates smaller) and an incompressible one
// (hits the pooled worst-case sizing) are exercised so a regression on either side
// is caught
func TestWriteMessageDeflateAllocs(t *testing.T) {
	corpora := []struct {
		name string
		gen  func(int) []byte
	}{
		{"compressible", makeCompressible},
		{"incompressible", incompressible},
	}
	for _, size := range []int{64, 1024, 16384, 262144} {
		for _, corpus := range corpora {
			c := newWriteConn(true)
			data := corpus.gen(size)
			assertAllocs(t, "WriteMessage/deflate/"+corpus.name+"/"+itoa(size), 0, func() {
				if err := c.WriteMessage(Text, data); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestReadPathAllocs pins NextReader plus a full drain to at most one allocation
// per message (the reader object itself); reads stream into a caller-supplied
// scratch, so the steady state must not allocate per frame or per Read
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

// TestCopyEchoAllocs pins io.Copy(NextWriter, NextReader) to at most two
// allocations per message (the reader and writer handles): io.Copy dispatches to
// messageReader.WriteTo, so stdlib's per-message 32 KiB copy buffer never appears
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
