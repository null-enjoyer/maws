package pmd

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
)

var ErrTooLarge = errors.New("pmd: decompressed message exceeds maximum size")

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

func NewWriter(level int) (*Writer, error) {
	return newWriter(stdlibFactory{}, level)
}

func (w *Writer) Level() int { return w.level }

func (w *Writer) Compress(dst, src []byte) []byte {
	w.aw.buf = dst
	w.fw.Reset(&w.aw)
	if len(src) > 0 {
		_, _ = w.fw.Write(src)
	}
	_ = w.fw.Flush()
	out := w.aw.buf
	w.aw.buf = nil
	if n := len(out); n >= 4 &&
		out[n-4] == 0x00 && out[n-3] == 0x00 &&
		out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out
}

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

type Reader struct {
	fr      FlateReader
	br      bytes.Reader
	tr      tailReader
	scratch [1]byte
}

func newReader(f FlateFactory) *Reader {
	return &Reader{fr: f.NewFlateReader()}
}

func NewReader() *Reader {
	return newReader(stdlibFactory{})
}

func (r *Reader) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	var err error
	if cap(src)-len(src) >= len(deflateTail) {
		r.br.Reset(append(src, deflateTail[:]...))
		err = r.fr.Reset(&r.br, nil)
	} else {
		r.tr.reset(src)
		err = r.fr.Reset(&r.tr, nil)
	}
	if err != nil {
		return dst[:start], err
	}
	return inflateLoop(r.fr, &r.scratch, dst, start, maxSize)
}

func inflateLoop(fr io.Reader, scratch *[1]byte, dst []byte, start, maxSize int) ([]byte, error) {
	ceiling := -1
	if maxSize > 0 {
		ceiling = start + maxSize + 1
	}

	for {
		if len(dst) == cap(dst) {
			pn, perr := fr.Read(scratch[:])
			if pn == 0 && (perr == io.EOF || perr == io.ErrUnexpectedEOF) {
				return dst, nil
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
		case io.EOF, io.ErrUnexpectedEOF:
			return dst, nil
		default:
			return dst[:start], err
		}
	}
}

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
