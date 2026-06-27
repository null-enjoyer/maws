package pmd

// maxFlateWindow is the maximum DEFLATE sliding-window (LZ77) size; the
// context-takeover dictionary is capped to the most recent 32 KiB of output.
const maxFlateWindow = 32 * 1024

// TakeoverWriter compresses successive messages through a single flate.Writer
// that is reset only once, so the LZ77 history carries across messages (context
// takeover) instead of being discarded per message.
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

func NewTakeoverWriter(level int) (*TakeoverWriter, error) {
	return newTakeoverWriter(stdlibFactory{}, level)
}

func (p *Pool) NewTakeoverWriter(level int) (*TakeoverWriter, error) {
	return newTakeoverWriter(p.f, level)
}

func (w *TakeoverWriter) Level() int { return w.level }

func (w *TakeoverWriter) Compress(dst, src []byte) []byte {
	w.aw.buf = dst
	// Reset the underlying writer only for the first message; later messages
	// keep the accumulated history that context takeover relies on.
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

// TakeoverReader inflates successive messages, carrying the previous output
// forward as the flate dictionary (dict) so back-references into earlier
// messages resolve, mirroring the peer's context-takeover writer.
type TakeoverReader struct {
	fr      FlateReader
	tr      tailReader
	dict    []byte
	scratch [1]byte
}

func newTakeoverReader(f FlateFactory) *TakeoverReader {
	return &TakeoverReader{fr: f.NewFlateReader()}
}

func NewTakeoverReader() *TakeoverReader {
	return newTakeoverReader(stdlibFactory{})
}

func (p *Pool) NewTakeoverReader() *TakeoverReader {
	return newTakeoverReader(p.f)
}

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
// message, retaining at most maxFlateWindow bytes.
func (r *TakeoverReader) updateDict(msg []byte) {
	// msg alone fills (or overfills) the window: keep only its tail.
	if len(msg) >= maxFlateWindow {
		if cap(r.dict) < maxFlateWindow {
			r.dict = make([]byte, maxFlateWindow)
		}
		r.dict = r.dict[:maxFlateWindow]
		copy(r.dict, msg[len(msg)-maxFlateWindow:])
		return
	}
	// Still room for the whole message: just append.
	if len(r.dict)+len(msg) <= maxFlateWindow {
		r.dict = append(r.dict, msg...)
		return
	}
	// Otherwise drop the oldest bytes to make room, then append msg.
	drop := len(r.dict) + len(msg) - maxFlateWindow
	n := copy(r.dict, r.dict[drop:])
	r.dict = r.dict[:n]
	r.dict = append(r.dict, msg...)
}
