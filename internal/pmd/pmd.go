// Package pmd implements the permessage-deflate (RFC 7692) payload codec:
// per-message DEFLATE compression with and without context takeover, a strict
// built-in inflater, a FlateFactory seam for the compressor and sharded codec
// pools
package pmd

import (
	"compress/flate"
	"errors"
	"io"
)

// ErrTooLarge is returned when a decompressed message would exceed the caller's
// maxSize limit
var ErrTooLarge = errors.New("pmd: decompressed message exceeds maximum size")

// errNoProgress guards a zero-length read with a nil error on a non-empty
// buffer, which would otherwise spin forever and defeat the maxSize ceiling
var errNoProgress = errors.New("pmd: decompressor made no progress")

// deflateTail is the empty stored block's LEN/NLEN removed by RFC 7692
var deflateTail = [4]byte{0x00, 0x00, 0xff, 0xff}

// inflateTail restores the sync flush and ends the stream with an empty block
var inflateTail = [9]byte{0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff}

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
	out, _ := w.compress(dst, src)
	return out
}

// compress is Compress reporting a Write or Flush failure, after which the
// output is unusable
func (w *Writer) compress(dst, src []byte) ([]byte, error) {
	w.aw.buf = dst
	w.fw.Reset(&w.aw)
	if len(src) > 0 {
		if _, err := w.fw.Write(src); err != nil {
			w.aw.buf = nil
			return dst, err
		}
	}
	if err := w.fw.Flush(); err != nil {
		w.aw.buf = nil
		return dst, err
	}
	out := w.aw.buf
	w.aw.buf = nil
	// Drop the 00 00 ff ff sync-flush terminator per RFC 7692
	if n := len(out); n >= 4 &&
		out[n-4] == 0x00 && out[n-3] == 0x00 &&
		out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out, nil
}

// tailReader feeds a compressed payload and inflateTail without copying src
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
	for t.tpos < len(inflateTail) && n < len(p) {
		p[n] = inflateTail[t.tpos]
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
	if t.tpos < len(inflateTail) {
		b := inflateTail[t.tpos]
		t.tpos++
		return b, nil
	}
	return 0, io.EOF
}

// Reader inflates one message per Decompress call with no context takeover
type Reader struct {
	inflater
}

type inflater struct {
	fr      flateReader // built on first use by the scan path
	frBuf   *[4096]byte // streamError's read buffer, built with fr
	tr      tailReader
	scratch [1]byte
	carry   []byte
	strict  strictInflater
}

func newReader() *Reader {
	return &Reader{}
}

// NewReader returns a Reader
func NewReader() *Reader {
	return newReader()
}

// Decompress appends the inflated form of src to dst and returns the result,
// failing if the output would exceed maxSize. On error the result has dst's
// length but may not share its array, and dst's spare capacity may have been
// overwritten.
func (r *Reader) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	return r.inflate(dst, src, nil, maxSize)
}

func (r *inflater) inflate(dst, src, dict []byte, maxSize int) ([]byte, error) {
	if len(dict) == 0 {
		out, err := r.strict.decode(dst, src, maxSize)
		if err == errRescan {
			err = r.streamError()
		}
		r.strict.release()
		if err != errRescan {
			return out, err
		}
	}
	return r.inflateScanned(dst, src, dict, maxSize)
}

// streamError names a one-pass rejection from the stream that failed, whose
// predecessors decoded. The scan path reports the first error its boundary
// scan finds from the failing block on, else what compress/flate reports for
// that stream. It returns errRescan if the stream decodes after all.
func (r *inflater) streamError() error {
	s := &r.strict
	scan := s.block
	scan.decoded = s.blockW - s.start
	end, _, err := scan.stream()
	if err != nil {
		return err
	}
	if r.fr == nil {
		r.fr = newFlateReader()
	}
	if r.frBuf == nil {
		r.frBuf = new([4096]byte)
	}
	r.tr.reset(s.src[s.streamPos:end])
	if err = r.fr.Reset(&r.tr, s.out[max(s.start, s.streamW-maxFlateWindow):s.streamW]); err != nil {
		return err
	}
	for {
		if _, err = r.fr.Read(r.frBuf[:]); err != nil {
			if err == io.EOF {
				return errRescan
			}
			return err
		}
	}
}

// inflateScanned validates boundaries before each compress/flate stream. It
// runs for takeover dictionaries and to report why the one-pass decoder
// rejected a message.
func (r *inflater) inflateScanned(dst, src, dict []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	scanner := deflateBoundary{src: src, limit: maxSize}
	streamStart := 0
	streamDict := dict
	for {
		end, done, err := scanner.stream()
		if err != nil {
			return dst[:start], err
		}
		if r.fr == nil {
			r.fr = newFlateReader()
		}
		r.tr.reset(src[streamStart:end])
		if err = r.fr.Reset(&r.tr, streamDict); err != nil {
			return dst[:start], err
		}
		dst, err = inflateLoop(r.fr, &r.scratch, dst, start, maxSize)
		if err != nil {
			return dst, err
		}
		if done {
			return dst, nil
		}
		streamStart = end
		streamDict = r.continueDict(dict, dst[start:])
	}
}

// continueDict carries history across BFINAL blocks within one message
func (r *inflater) continueDict(dict, output []byte) []byte {
	if len(output) >= maxFlateWindow {
		return output[len(output)-maxFlateWindow:]
	}
	if len(dict) == 0 {
		return output
	}
	if keep := maxFlateWindow - len(output); len(dict) > keep {
		dict = dict[len(dict)-keep:]
	}
	if cap(r.carry) < len(dict)+len(output) {
		r.carry = make([]byte, 0, maxFlateWindow)
	}
	r.carry = append(r.carry[:0], dict...)
	r.carry = append(r.carry, output...)
	return r.carry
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
			if pn == 0 && perr == io.EOF {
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
			case io.EOF:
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
		case io.EOF:
			return dst, nil
		default:
			return dst[:start], err
		}
	}
}

// ensureRoom doubles dst's capacity when full, clamped to ceiling. ok is false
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
