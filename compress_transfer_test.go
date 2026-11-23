package maws

import (
	"bufio"
	"bytes"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
)

func TestCompressedCopyOwnsBufferUntilWriterCloses(t *testing.T) {
	for _, size := range []int{1024, 64 << 10, 64<<10 + 1, 96 << 10, 128<<10 - 1, 256 << 10, 1 << 20} {
		for _, same := range []bool{false, true} {
			a := bytes.Repeat([]byte("a"), size)
			b := bytes.Repeat([]byte("b"), size)
			source := newDeflateReadEchoConn(cat(compressedClientFrame(a), compressedClientFrame(b)))
			capture := &handshakeCaptureConn{}
			target := newDeflateReadEchoConn(nil)
			if same {
				target = source
			}
			target.conn = capture
			for range 3 {
				_, r, err := source.NextReader()
				if err != nil {
					t.Fatal(err)
				}
				w, err := target.NextWriter(Binary)
				if err != nil {
					t.Fatal(err)
				}
				n, err := io.Copy(w, r)
				if err != nil || n != int64(size) {
					t.Fatalf("copy: %d %v", n, err)
				}
				// Read the next message through the pooled inflate path while the
				// writer still holds the transferred buffer
				_, nr, err := source.NextReader()
				if err != nil {
					t.Fatal(err)
				}
				next, err := io.ReadAll(nr)
				if err != nil || !bytes.Equal(next, b) {
					t.Fatalf("next message: %v", err)
				}
				// The old reader no longer owns the buffer staged by the pending writer
				if n, err := r.Read(make([]byte, 1)); n != 0 || err != io.EOF {
					t.Fatalf("stale read: %d %v", n, err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				h, payload := readFrame(t, bufio.NewReader(bytes.NewReader(capture.wire.Bytes())))
				if !h.FIN || h.Opcode != frame.OpBinary {
					t.Fatalf("header: %+v", h)
				}
				if h.RSV1 {
					payload, err = pmd.Decompress(nil, payload, size)
					if err != nil {
						t.Fatal(err)
					}
				}
				if !bytes.Equal(payload, a) {
					t.Fatalf("size=%d same=%t: next read changed staged output", size, same)
				}
				capture.wire.Reset()
			}
		}
	}
}

func TestCompressedCopyPreservesExistingWriterAndPartialReader(t *testing.T) {
	for _, reps := range []int{14000, 70000} {
		testCompressedCopyPreservesExistingWriterAndPartialReader(t, bytes.Repeat([]byte("payload"), reps))
	}
}

func testCompressedCopyPreservesExistingWriterAndPartialReader(t *testing.T, body []byte) {
	for _, skip := range []int{0, 17} {
		for _, prefix := range []string{"", "prefix"} {
			c := newDeflateReadEchoConn(compressedClientFrame(body))
			_, warm, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, warm); err != nil {
				t.Fatal(err)
			}
			capture := &handshakeCaptureConn{}
			c.conn = capture
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(r, make([]byte, skip)); err != nil {
				t.Fatal(err)
			}
			w, err := c.NextWriter(Binary)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(w, prefix); err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(w, r); err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(w, "suffix"); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			h, out := readFrame(t, bufio.NewReader(bytes.NewReader(capture.wire.Bytes())))
			if h.RSV1 {
				out, err = pmd.Decompress(nil, out, len(body)+len(prefix)+len("suffix"))
				if err != nil {
					t.Fatal(err)
				}
			}
			want := append([]byte(prefix), body[skip:]...)
			want = append(want, "suffix"...)
			if !bytes.Equal(out, want) {
				t.Fatalf("len=%d skip=%d prefix=%q: corrupted output", len(body), skip, prefix)
			}
		}
	}
}

func TestEmptyCompressedCopyDoesNotUseClosedWriter(t *testing.T) {
	source := newDeflateReadEchoConn(compressedClientFrame(nil))
	target := newDeflateReadEchoConn(nil)
	w, err := target.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	_, r, err := source.NextReader()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(w, r); n != 0 || err != nil {
		t.Fatalf("empty copy: %d %v", n, err)
	}
}

// Sizes above the heap retention threshold reuse a pooled buffer and move it to
// an empty compressed writer, including below MinMid
func TestCompressedCopyTransfersAboveRetentionThreshold(t *testing.T) {
	for _, tc := range []struct {
		size     int
		transfer bool
	}{
		{64 << 10, false}, {64<<10 + 1, true}, {96 << 10, true}, {128<<10 - 1, true}, {128 << 10, true},
	} {
		body := bytes.Repeat([]byte("abcdefgh"), tc.size/8+1)[:tc.size]
		c := newDeflateReadEchoConn(compressedClientFrame(body))
		for i := range 2 {
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			w, err := c.NextWriter(Binary)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(w, r); err != nil {
				t.Fatal(err)
			}
			if i == 1 {
				moved := c.writerCompRef != nil && cap(*c.writerCompRef) == pool.MinMid
				if moved != tc.transfer {
					t.Fatalf("size=%d: transfer=%t, want %t", tc.size, moved, tc.transfer)
				}
				if tc.transfer && c.readInflatedRef != nil {
					t.Fatalf("size=%d: reader kept the transferred buffer", tc.size)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// A limit below MinMid keeps the band off the mid pool
func TestInflateBandRespectsReadLimit(t *testing.T) {
	for _, tc := range []struct{ hint, limit, want int }{
		{64 << 10, 0, 0},
		{64<<10 + 1, 0, pool.MinMid},
		{96 << 10, 0, pool.MinMid},
		{96 << 10, 100 << 10, 0},
		{96 << 10, pool.MinMid, pool.MinMid},
		{200 << 10, 0, 200 << 10},
		{pool.MaxMid, 0, pool.MaxMid},
		{pool.MaxMid + 1, 0, 0},
	} {
		if got := midInflateSize(tc.hint, tc.limit); got != tc.want {
			t.Errorf("midInflateSize(%d, %d) = %d, want %d", tc.hint, tc.limit, got, tc.want)
		}
	}
}
