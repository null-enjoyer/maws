package pmd

// maxFlateWindow caps the context-takeover dictionary to the most recent 32 KiB
// (the DEFLATE sliding-window size)
const maxFlateWindow = 32 * 1024

// TakeoverWriter compresses successive messages through one flate.Writer reset
// only once, so the LZ77 history carries across messages (context takeover)
type TakeoverWriter struct {
	fw      FlateWriter
	aw      appendWriter
	level   int
	started bool
}

func newTakeoverWriter(f FlateFactory, level int) (*TakeoverWriter, error) {
	fw, err := f.NewFlateWriter(level)
	if err != nil {
		return nil, err
	}
	return &TakeoverWriter{fw: fw, level: level}, nil
}

// NewTakeoverWriter returns a context-takeover writer at the given level backed
// by the stdlib flate engine
func NewTakeoverWriter(level int) (*TakeoverWriter, error) {
	return newTakeoverWriter(stdlibFactory{}, level)
}

// NewTakeoverWriter returns a context-takeover writer at the given level backed
// by the pool's flate factory
func (p *Pool) NewTakeoverWriter(level int) (*TakeoverWriter, error) {
	return newTakeoverWriter(p.f, level)
}

// Level reports the compression level the writer was created with
func (w *TakeoverWriter) Level() int { return w.level }

// Reset drops the carried LZ77 history so the writer can be reused on a fresh
// connection without leaking a prior peer's compression context
func (w *TakeoverWriter) Reset() {
	w.aw.buf = nil
	w.started = false
}

// Compress appends the deflated form of src to dst, keeping the LZ77 history
// from prior messages so back-references resolve across the stream
func (w *TakeoverWriter) Compress(dst, src []byte) []byte {
	w.aw.buf = dst
	// Reset only for the first message so later messages keep the takeover history
	if !w.started {
		w.fw.Reset(&w.aw)
		w.started = true
	}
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

// TakeoverReader inflates successive messages, carrying previous output forward
// as the flate dictionary so back-references into earlier messages resolve
type TakeoverReader struct {
	fr      FlateReader
	tr      tailReader
	dict    []byte
	scratch [1]byte
}

func newTakeoverReader(f FlateFactory) *TakeoverReader {
	return &TakeoverReader{fr: f.NewFlateReader()}
}

// NewTakeoverReader returns a context-takeover reader backed by the stdlib
// flate engine
func NewTakeoverReader() *TakeoverReader {
	return newTakeoverReader(stdlibFactory{})
}

// NewTakeoverReader returns a context-takeover reader backed by the pool's
// flate factory
func (p *Pool) NewTakeoverReader() *TakeoverReader {
	return newTakeoverReader(p.f)
}

// Reset drops the carried dictionary so the reader can be reused on a fresh
// connection without leaking a prior peer's decompression context
func (r *TakeoverReader) Reset() {
	r.tr.reset(nil)
	r.dict = r.dict[:0]
}

// Decompress appends the inflated form of src to dst, carrying earlier output
// forward as the flate dictionary, and fails if the output would exceed maxSize
func (r *TakeoverReader) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	r.tr.reset(src)
	if err := r.fr.Reset(&r.tr, r.dict); err != nil {
		return dst[:start], err
	}

	out, err := inflateLoop(r.fr, &r.scratch, dst, start, maxSize)
	if err != nil {
		return out, err
	}
	r.updateDict(out[start:])
	return out, nil
}

// updateDict slides the dictionary window forward to end with the latest
// message, retaining at most maxFlateWindow bytes
func (r *TakeoverReader) updateDict(msg []byte) {
	// msg alone fills the window: keep only its tail
	if len(msg) >= maxFlateWindow {
		if cap(r.dict) < maxFlateWindow {
			r.dict = make([]byte, maxFlateWindow)
		}
		r.dict = r.dict[:maxFlateWindow]
		copy(r.dict, msg[len(msg)-maxFlateWindow:])
		return
	}
	if len(r.dict)+len(msg) <= maxFlateWindow {
		r.dict = append(r.dict, msg...)
		return
	}
	// Drop the oldest bytes to make room, then append msg
	drop := len(r.dict) + len(msg) - maxFlateWindow
	n := copy(r.dict, r.dict[drop:])
	r.dict = r.dict[:n]
	r.dict = append(r.dict, msg...)
}
