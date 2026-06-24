// Package pmd implements the RFC 7692 permessage-deflate message codec:
// per-message DEFLATE compression and decompression with the §7.2.1 tail
// handling, no-context-takeover dictionary reset, pooled flate.Writer and
// flate.Reader reuse, and a hard decompression-size cap (zip-bomb safety).
//
// Clean-room: written from RFC 7692 and the compress/flate public godoc only.
// stdlib-only (compress/flate).
//
// # Tail handling (RFC 7692 §7.2.1)
//
// A permessage-deflate message body is a DEFLATE stream terminated by a sync
// flush, i.e. an empty stored block with the bytes 0x00 0x00 0xFF 0xFF. On the
// wire those four trailing bytes are removed by the sender and re-appended by
// the receiver before inflating. Compress strips them; Decompress appends them.
//
// # No-context-takeover
//
// Each message is compressed and decompressed independently: the DEFLATE
// dictionary is reset per message (Writer.Compress resets the compressor,
// Decompress resets the inflater with a nil dictionary), so no state crosses
// message boundaries. Context takeover (a retained cross-message dictionary) is
// a later slice; the flate.Resetter preset-dictionary support it depends on is
// validated by this package's tests (TestFlateResetterSupportsDictionary).
//
// # Decompression-bomb safety
//
// Decompress enforces a caller-supplied maximum decompressed size. The output
// buffer's capacity is bounded so a small highly-compressible frame cannot
// expand memory beyond that cap before the limit is detected; past the cap
// ErrTooLarge is returned. A maxSize <= 0 disables the cap (explicit opt-out).
package pmd

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
)

// ErrTooLarge is returned by Decompress when the decompressed message would
// exceed the supplied maximum size. It is a preallocated sentinel (no per-call
// allocation on the bomb path).
var ErrTooLarge = errors.New("pmd: decompressed message exceeds maximum size")

// deflateTail is the 4-byte empty-stored-block emitted by a DEFLATE sync flush
// (RFC 7692 §7.2.1). Compress strips this suffix; Decompress re-appends it.
var deflateTail = [4]byte{0x00, 0x00, 0xff, 0xff}

const (
	// minLevel and maxLevel bound the compress/flate compression levels
	// (flate.HuffmanOnly == -2 through flate.BestCompression == 9, which also
	// covers flate.DefaultCompression == -1, NoCompression == 0, BestSpeed == 1).
	minLevel = flate.HuffmanOnly
	maxLevel = flate.BestCompression
)

// appendWriter is an io.Writer that appends to an owned byte slice. It lets the
// pooled flate.Writer emit straight into a caller-provided destination buffer
// without an intermediate bytes.Buffer copy. It lives as a field of Writer so
// taking its address (to satisfy io.Writer) boxes a pointer, which does not
// allocate.
type appendWriter struct {
	buf []byte
}

func (a *appendWriter) Write(p []byte) (int, error) {
	a.buf = append(a.buf, p...)
	return len(p), nil
}

// Writer compresses permessage-deflate messages with no context takeover. It is
// not safe for concurrent use; one Writer compresses one message at a time. The
// underlying FlateWriter is supplied by a FlateFactory (stdlib by default).
type Writer struct {
	fw    FlateWriter
	aw    appendWriter
	level int
}

// newWriter returns a Writer at the given compression level whose compressor is
// built by f. The level must be in the flate range [flate.HuffmanOnly,
// flate.BestCompression]; otherwise the engine's error is returned.
func newWriter(f FlateFactory, level int) (*Writer, error) {
	fw, err := f.NewFlateWriter(level)
	if err != nil {
		return nil, err
	}
	return &Writer{fw: fw, level: level}, nil
}

// NewWriter returns a Writer at the given compression level backed by the stdlib
// engine. It is the back-compat wrapper over newWriter(stdlibFactory{}, level).
func NewWriter(level int) (*Writer, error) {
	return newWriter(stdlibFactory{}, level)
}

// Level reports the compression level the Writer was created with.
func (w *Writer) Level() int { return w.level }

// Compress appends the permessage-deflate body of src to dst and returns the
// extended slice. The DEFLATE dictionary is reset before compression (no
// context takeover) and the trailing 0x00 0x00 0xFF 0xFF sync-flush marker is
// stripped (RFC 7692 §7.2.1). An empty src compresses to the single byte 0x00.
//
// Compress never fails: the only error source in compress/flate is an invalid
// level, which NewWriter rejects up front.
func (w *Writer) Compress(dst, src []byte) []byte {
	w.aw.buf = dst
	// Reset clears the compressor's history/dictionary -> no context takeover.
	w.fw.Reset(&w.aw)
	if len(src) > 0 {
		// appendWriter.Write never errors, so flate.Writer.Write cannot either.
		_, _ = w.fw.Write(src)
	}
	// Flush emits a sync flush ending in the 4-byte empty stored block.
	_ = w.fw.Flush()
	out := w.aw.buf
	w.aw.buf = nil // do not pin the caller's buffer in the pooled Writer
	// Strip the sync-flush marker (RFC 7692 §7.2.1). Flush always produces it;
	// the explicit check keeps the strip safe if that ever fails to hold.
	if n := len(out); n >= 4 &&
		out[n-4] == 0x00 && out[n-3] == 0x00 &&
		out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out
}

// tailReader presents src followed by the 4-byte deflateTail as a single
// io.Reader, without copying src. It also implements io.ByteReader so the flate
// inflater consumes it directly instead of wrapping it in an allocating
// bufio.Reader. It is a field of Reader and reused across messages.
type tailReader struct {
	src  []byte
	pos  int // index into src
	tpos int // index into deflateTail (0..4)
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

// Reader decompresses permessage-deflate messages with no context takeover and
// a decompression-size cap. It is not safe for concurrent use. The underlying
// FlateReader is supplied by a FlateFactory (stdlib by default); it is both the
// io.Reader drained per message and the dictionary-aware resetter (one field
// replaces the former separate flate reader + Resetter).
type Reader struct {
	fr      FlateReader
	br      bytes.Reader // src‖tail view fed to the inflater's fast *bytes.Reader path; reused per message
	tr      tailReader   // fallback tail-appender for the rare src with <4 bytes spare capacity
	scratch [1]byte      // EOF-probe byte; a Reader field so the probe never allocates
}

// newReader returns a Reader whose inflater is built by f and Reset-reused per
// message.
func newReader(f FlateFactory) *Reader {
	return &Reader{fr: f.NewFlateReader()}
}

// NewReader returns a Reader backed by the stdlib engine. It is the back-compat
// wrapper over newReader(stdlibFactory{}).
func NewReader() *Reader {
	return newReader(stdlibFactory{})
}

// Decompress appends the inflated permessage-deflate body of src to dst and
// returns the extended slice. The 0x00 0x00 0xFF 0xFF sync-flush marker is
// re-appended before inflating (RFC 7692 §7.2.1) and the inflater is reset with
// no dictionary (no context takeover).
//
// If maxSize > 0 and the decompressed output would exceed it, ErrTooLarge is
// returned and dst is returned truncated to its original length; the output
// buffer never grows past maxSize+1 bytes, so a zip bomb cannot exhaust memory.
// A maxSize <= 0 disables the cap.
//
// On any error dst is returned at its original length (no partial output).
func (r *Reader) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	// Feed the inflater a *bytes.Reader over a contiguous body‖sync-flush-tail
	// slice: a *bytes.Reader is an io.ByteReader, so flate skips the allocating
	// bufio.Reader wrap, and engines that fast-path a concrete *bytes.Reader source
	// (e.g. the klauspost submodule's inlined decoder) reach it instead of the slow
	// per-byte generic path. With >=4 bytes spare the 4-byte tail appends in place
	// (zero alloc); with no spare, fall back to tailReader, which streams the tail
	// without forcing a realloc.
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

// inflateLoop drains fr into dst until end of message, enforcing the maxSize
// decompression-bomb cap, and returns the extended slice. It is shared by the
// no-context-takeover Reader and the context-takeover TakeoverReader, whose
// only differences are the pre-loop Reset (dictionary) and the post-loop
// dictionary update — the inflate-and-cap core is identical.
//
// scratch is a caller-owned 1-byte buffer used to probe for end of message
// when dst is exactly full: a message that ends precisely at the buffer
// capacity (e.g. a 1 KiB or 64 KiB output, which lands on a growth boundary)
// would otherwise force one final doubling of the buffer just to read the
// inflater's zero-byte EOF. The probe reads that terminating byte-or-EOF into
// fixed scratch instead, so the common power-of-two message sizes cost one
// fewer allocation. scratch must be a field of the (pooled / conn-owned)
// Reader so the probe never itself allocates.
func inflateLoop(fr io.Reader, scratch *[1]byte, dst []byte, start, maxSize int) ([]byte, error) {
	ceiling := -1
	if maxSize > 0 {
		// Bound total capacity to maxSize+1 bytes of output so reading one byte
		// past the cap is detectable while memory stays bounded.
		ceiling = start + maxSize + 1
	}

	for {
		if len(dst) == cap(dst) {
			// Buffer full. Probe one byte before paying for a growth: if the
			// message ended exactly here, the inflater returns (0, EOF) into
			// scratch and no growth (allocation) is needed — the optimization.
			pn, perr := fr.Read(scratch[:])
			if pn == 0 && (perr == io.EOF || perr == io.ErrUnexpectedEOF) {
				// Clean end exactly at capacity. ErrUnexpectedEOF is expected:
				// the appended sync flush is a non-final block, so the inflater
				// reports it after the complete message (RFC 7692 §7.2.1).
				return dst, nil
			}
			// Not a clean terminal: the message continues (pn==1), or the read
			// stalled (pn==0, perr==nil), or it errored. In every case fall back
			// to the growth path so progress is made and termination stays bounded
			// by the ceiling — never spin in place on a hostile stream. Enforce
			// the bomb cap against any probed byte before committing it.
			if maxSize > 0 && (len(dst)+pn)-start > maxSize {
				return dst[:start], ErrTooLarge
			}
			var ok bool
			dst, ok = ensureRoom(dst, ceiling)
			if !ok {
				// Capped: output already reached maxSize+1.
				return dst[:start], ErrTooLarge
			}
			if pn > 0 {
				dst = append(dst, scratch[0])
			}
			switch perr {
			case nil:
				// keep reading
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
			// keep reading
		case io.EOF, io.ErrUnexpectedEOF:
			return dst, nil
		default:
			return dst[:start], err
		}
	}
}

// ensureRoom guarantees dst has at least one byte of spare capacity. When
// ceiling >= 0, total capacity is never grown beyond ceiling; if the buffer is
// full and already at the ceiling, ok is false.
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

// Pooling (getWriter/putWriter/getReader/putReader) and the Compress/Decompress
// entry points live on *Pool in factory.go, so each deflate engine gets its own
// pool set; the package-level Compress/Decompress there are thin wrappers over
// the stdlib defaultPool.
