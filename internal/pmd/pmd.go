// Package pmd implements the permessage-deflate (RFC 7692) payload codec:
// per-message DEFLATE compression with and without context takeover, plus a
// pluggable FlateFactory seam and sharded codec pools
package pmd

import (
	"compress/flate"
	"errors"
	"io"
)

// ErrTooLarge is returned when a decompressed message would exceed the caller's
// maxSize limit; the bomb guard stops before allocating past it
var ErrTooLarge = errors.New("pmd: decompressed message exceeds maximum size")

// errNoProgress is returned when the flate engine yields a zero-length read with
// a nil error on a non-empty buffer, which would otherwise spin forever and
// defeat the maxSize ceiling
var errNoProgress = errors.New("pmd: decompressor made no progress")

// deflateTail is the empty-block terminator (BFINAL=0, BTYPE=00, len/nlen) that
// RFC 7692 strips from each message on the wire; the receiver re-appends it
var deflateTail = [4]byte{0x00, 0x00, 0xff, 0xff}

const (
	minLevel = flate.HuffmanOnly
	maxLevel = flate.BestCompression
)

type appendWriter struct {
	buf []byte
}

func (a *appendWriter) Write(p []byte) (int, error) {
	a.buf = append(a.buf, p...)
	return len(p), nil
}

// Writer compresses one message per Compress call with no context takeover
type Writer struct {
	fw    FlateWriter
	aw    appendWriter
	level int
}

func newWriter(f FlateFactory, level int) (*Writer, error) {
	fw, err := f.NewFlateWriter(level)
	if err != nil {
		return nil, err
	}
	return &Writer{fw: fw, level: level}, nil
}

// NewWriter returns a Writer at the given compression level backed by the
// stdlib flate engine
func NewWriter(level int) (*Writer, error) {
	return newWriter(stdlibFactory{}, level)
}

// Level reports the compression level the Writer was created with
func (w *Writer) Level() int { return w.level }

// Compress appends the deflated form of src to dst and returns the result,
// with the RFC 7692 sync-flush terminator stripped
func (w *Writer) Compress(dst, src []byte) []byte {
	w.aw.buf = dst
	w.fw.Reset(&w.aw)
	if len(src) > 0 {
		_, _ = w.fw.Write(src)
	}
	_ = w.fw.Flush()
	out := w.aw.buf
	w.aw.buf = nil
	// Drop the 00 00 ff ff sync-flush terminator per RFC 7692
	if n := len(out); n >= 4 &&
		out[n-4] == 0x00 && out[n-3] == 0x00 &&
		out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out
}

// tailReader feeds a compressed payload followed by the 4-byte deflate
// terminator without copying src, for when src lacks capacity to append in place
type tailReader struct {
	src  []byte
	pos  int
	tpos int
}

func (t *tailReader) reset(src []byte) {
	t.src = src
	t.pos = 0
	t.tpos = 0
}

func (t *tailReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n := 0
	if t.pos < len(t.src) {
		c := copy(p, t.src[t.pos:])
		t.pos += c
		n += c
	}
	for t.tpos < len(deflateTail) && n < len(p) {
		p[n] = deflateTail[t.tpos]
		t.tpos++
		n++
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (t *tailReader) ReadByte() (byte, error) {
	if t.pos < len(t.src) {
		b := t.src[t.pos]
		t.pos++
		return b, nil
	}
	if t.tpos < len(deflateTail) {
		b := deflateTail[t.tpos]
		t.tpos++
		return b, nil
	}
	return 0, io.EOF
}

// Reader inflates one message per Decompress call with no context takeover
type Reader struct {
	fr      FlateReader
	tr      tailReader
	scratch [1]byte
}

func newReader(f FlateFactory) *Reader {
	return &Reader{fr: f.NewFlateReader()}
}

// NewReader returns a Reader backed by the stdlib flate engine
func NewReader() *Reader {
	return newReader(stdlibFactory{})
}

// Decompress appends the inflated form of src to dst and returns the result,
// failing if the output would exceed maxSize
func (r *Reader) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	// Stitch the deflate terminator on via tailReader, which treats src as
	// read-only and never writes past its length into caller memory
	r.tr.reset(src)
	if err := r.fr.Reset(&r.tr, nil); err != nil {
		return dst[:start], err
	}
	return inflateLoop(r.fr, &r.scratch, dst, start, maxSize)
}

// inflateLoop reads from fr into dst, growing it as needed, until EOF or the
// maxSize ceiling. ceiling is one byte past the allowed end so a final scratch
// read can detect overflow without allocating for it
func inflateLoop(fr io.Reader, scratch *[1]byte, dst []byte, start, maxSize int) ([]byte, error) {
	ceiling := -1
	if maxSize > 0 {
		ceiling = start + maxSize + 1
	}

	for {
		// dst full: probe one byte into scratch before committing to a growth
		if len(dst) == cap(dst) {
			pn, perr := fr.Read(scratch[:])
			if pn == 0 && (perr == io.EOF || perr == io.ErrUnexpectedEOF) {
				return dst, nil
			}
			if pn == 0 && perr == nil {
				return dst[:start], errNoProgress
			}
			if maxSize > 0 && (len(dst)+pn)-start > maxSize {
				return dst[:start], ErrTooLarge
			}
			var ok bool
			dst, ok = ensureRoom(dst, ceiling)
			if !ok {
				return dst[:start], ErrTooLarge
			}
			if pn > 0 {
				dst = append(dst, scratch[0])
			}
			switch perr {
			case nil:
			case io.EOF, io.ErrUnexpectedEOF:
				return dst, nil
			default:
				return dst[:start], perr
			}
			continue
		}
		n, err := fr.Read(dst[len(dst):cap(dst)])
		dst = dst[:len(dst)+n]
		if maxSize > 0 && len(dst)-start > maxSize {
			return dst[:start], ErrTooLarge
		}
		switch err {
		case nil:
			if n == 0 {
				return dst[:start], errNoProgress
			}
		case io.EOF, io.ErrUnexpectedEOF:
			return dst, nil
		default:
			return dst[:start], err
		}
	}
}

// ensureRoom doubles dst's capacity when full, clamped to ceiling; ok is false
// when no further room is permitted
func ensureRoom(dst []byte, ceiling int) (out []byte, ok bool) {
	if len(dst) < cap(dst) {
		return dst, true
	}
	target := cap(dst) * 2
	if target < 512 {
		target = 512
	}
	if ceiling >= 0 && target > ceiling {
		target = ceiling
	}
	if target <= cap(dst) {
		return dst, false
	}
	nb := make([]byte, len(dst), target)
	copy(nb, dst)
	return nb, true
}
