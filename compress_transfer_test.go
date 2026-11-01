package maws

import (
	"bufio"
	"bytes"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
)

func TestCompressedCopyOwnsBufferUntilWriterCloses(t *testing.T) {
	for _, size := range []int{1024, 64 << 10, 256 << 10, 1 << 20} {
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
				_, next, err := source.ReadMessage()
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
	body := bytes.Repeat([]byte("payload"), 70000)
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
				t.Fatalf("skip=%d prefix=%q: corrupted output", skip, prefix)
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
