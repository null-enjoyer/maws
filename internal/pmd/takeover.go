// Context-takeover permessage-deflate codec (RFC 7692). This file adds the
// retained-state counterparts to the no-context-takeover Writer/Reader in
// pmd.go: a TakeoverWriter whose flate.Writer is NEVER reset between messages
// (its LZ77 dictionary persists, so message N can back-reference earlier
// messages' bytes) and a TakeoverReader that carries the matching 32 KiB
// sliding-window dictionary across messages via flate.Resetter.
//
// Clean-room: written from RFC 7692, RFC 1951, and the compress/flate public
// godoc only. The flate engine is reached through the FlateWriter/FlateReader/
// FlateFactory seam (factory.go), so this file names no stdlib flate type.
//
// # What "context takeover" means (RFC 7692 §7.1.1)
//
// Without context takeover each message is an independent DEFLATE stream (the
// dictionary resets per message — pmd.go's Writer/Reader). WITH context
// takeover the compressor keeps its LZ77 sliding window across messages, so a
// sequence of similar messages compresses dramatically better: the second and
// later messages back-reference the first instead of re-emitting it. This is
// maws's headline RFC 7692 superiority over gorilla (which only ever does
// no-context-takeover; SPEC §4 / delta 2).
//
// # Flush boundaries (RFC 7692 §7.2.1)
//
// Each message is still terminated by a sync flush (00 00 FF FF), which
// Compress strips and Decompress re-appends — identical to the no-takeover
// path. The crucial difference is that the sync flush does NOT clear the
// dictionary on either side: it only marks a byte-aligned message boundary in
// an otherwise continuous, window-preserving stream.
//
// # Memory bound (per direction)
//
// State is bounded and independent of message count or total bytes exchanged:
//   - TakeoverWriter: one flate.Writer (fixed-size compressor state — a 32 KiB
//     window plus its hash tables) writing into the caller's dst buffer.
//   - TakeoverReader: one flate.Reader plus a rolling preset dictionary capped
//     at maxFlateWindow (32 KiB) — the largest window the peer compressor could
//     have referenced.
//
// So a takeover-enabled connection retains O(1) fixed flate state + 32 KiB per
// active direction; nothing grows with traffic.
package pmd

// maxFlateWindow is the DEFLATE LZ77 sliding-window size (RFC 1951 §2): 32 KiB.
// A context-takeover decompressor's preset dictionary for the next message is
// the last maxFlateWindow bytes of all previously decompressed output — the
// most the peer compressor's window could span.
const maxFlateWindow = 32 * 1024

// TakeoverWriter compresses a connection's outbound permessage-deflate message
// stream WITH context takeover: the flate.Writer is bound once and never reset,
// so its LZ77 dictionary is retained across messages. It is not safe for
// concurrent use; one TakeoverWriter serves one stream in message order.
type TakeoverWriter struct {
	fw      FlateWriter
	aw      appendWriter
	level   int
	started bool
}

// newTakeoverWriter returns a TakeoverWriter at the given compression level whose
// compressor is built by f. The level must be in the flate range
// [flate.HuffmanOnly, flate.BestCompression]; otherwise the engine's error is
// returned.
func newTakeoverWriter(f FlateFactory, level int) (*TakeoverWriter, error) {
	fw, err := f.NewFlateWriter(level)
	if err != nil {
		return nil, err
	}
	return &TakeoverWriter{fw: fw, level: level}, nil
}

// NewTakeoverWriter returns a TakeoverWriter at the given compression level
// backed by the stdlib engine. Back-compat wrapper over the stdlib factory.
func NewTakeoverWriter(level int) (*TakeoverWriter, error) {
	return newTakeoverWriter(stdlibFactory{}, level)
}

// NewTakeoverWriter returns a TakeoverWriter built from the pool's engine.
func (p *Pool) NewTakeoverWriter(level int) (*TakeoverWriter, error) {
	return newTakeoverWriter(p.f, level)
}

// Level reports the compression level the TakeoverWriter was created with.
func (w *TakeoverWriter) Level() int { return w.level }

// Compress appends the permessage-deflate body of the next message to dst and
// returns the extended slice. Unlike Writer.Compress it does NOT reset the
// compressor: the dictionary built from previous messages is retained (context
// takeover). The trailing 0x00 0x00 0xFF 0xFF sync-flush marker is stripped
// (RFC 7692 §7.2.1); the flush keeps the dictionary intact. An empty src emits
// the single byte 0x00 and leaves the dictionary unchanged.
//
// Compress never fails: the only error source in compress/flate is an invalid
// level, which NewTakeoverWriter rejects up front.
func (w *TakeoverWriter) Compress(dst, src []byte) []byte {
	w.aw.buf = dst
	if !w.started {
		// Bind the compressor to our appendWriter exactly once. The dictionary
		// is empty for the first message; it is NEVER reset again, so from the
		// second message on the window carries across boundaries — the takeover
		// behavior. (Reset only rebinds the destination here; it does not clear
		// state we want, because there is no prior state on the first call.)
		w.fw.Reset(&w.aw)
		w.started = true
	}
	if len(src) > 0 {
		// appendWriter.Write never errors, so flate.Writer.Write cannot either.
		_, _ = w.fw.Write(src)
	}
	// Flush emits a sync flush ending in the 4-byte empty stored block WITHOUT
	// terminating the stream, so the next message continues the same window.
	_ = w.fw.Flush()
	out := w.aw.buf
	w.aw.buf = nil // do not pin the caller's buffer between messages
	if n := len(out); n >= 4 &&
		out[n-4] == 0x00 && out[n-3] == 0x00 &&
		out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out
}

// TakeoverReader decompresses a connection's inbound permessage-deflate message
// stream WITH context takeover: it carries a rolling 32 KiB preset dictionary
// (the last maxFlateWindow bytes of decompressed output) and Resets the
// inflater with it before each message, reproducing the peer compressor's
// retained window. It is not safe for concurrent use. A decompression-size cap
// (zip-bomb safety) is enforced identically to the no-takeover Reader.
type TakeoverReader struct {
	fr      FlateReader
	tr      tailReader
	dict    []byte  // rolling preset dictionary: last <= maxFlateWindow decompressed bytes
	scratch [1]byte // EOF-probe byte (see inflateLoop); a field so the probe never allocates
}

// newTakeoverReader returns a TakeoverReader whose inflater is built by f and
// Reset-reused per message with the carried dictionary.
func newTakeoverReader(f FlateFactory) *TakeoverReader {
	return &TakeoverReader{fr: f.NewFlateReader()}
}

// NewTakeoverReader returns a TakeoverReader backed by the stdlib engine.
// Back-compat wrapper over the stdlib factory.
func NewTakeoverReader() *TakeoverReader {
	return newTakeoverReader(stdlibFactory{})
}

// NewTakeoverReader returns a TakeoverReader built from the pool's engine.
func (p *Pool) NewTakeoverReader() *TakeoverReader {
	return newTakeoverReader(p.f)
}

// Decompress appends the inflated body of the next message to dst and returns
// the extended slice. The 0x00 0x00 0xFF 0xFF sync-flush marker is re-appended
// before inflating (RFC 7692 §7.2.1) and the inflater is Reset with the carried
// sliding-window dictionary (context takeover) — for the first message the
// dictionary is empty, i.e. a fresh stream.
//
// The maxSize cap behaves exactly as Reader.Decompress: if maxSize > 0 and the
// decompressed output would exceed it, ErrTooLarge is returned, dst is returned
// truncated to its original length, and the output buffer never grows past
// maxSize+1 bytes. A maxSize <= 0 disables the cap. On any error dst is returned
// at its original length (no partial output) AND the dictionary is left
// unchanged, so a failed message cannot corrupt the window for later ones.
func (r *TakeoverReader) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	start := len(dst)
	r.tr.reset(src)
	// Reset WITH the retained dictionary: this is what carries the LZ77 context
	// across messages. flate uses the last maxFlateWindow bytes of dict.
	if err := r.fr.Reset(&r.tr, r.dict); err != nil {
		return dst[:start], err
	}

	// Shared inflate-and-cap core (see inflateLoop). On success — and only on
	// success — extend the rolling dictionary with the bytes this message
	// produced, so a failed message cannot corrupt the window for later ones.
	out, err := inflateLoop(r.fr, &r.scratch, dst, start, maxSize)
	if err != nil {
		return out, err
	}
	r.updateDict(out[start:])
	return out, nil
}

// updateDict appends a successfully decompressed message's bytes to the rolling
// preset dictionary, retaining only the last maxFlateWindow bytes — the window
// the peer compressor could have back-referenced. Bounded: r.dict never exceeds
// maxFlateWindow, so per-connection memory stays bounded regardless of how many
// or how large the messages are.
func (r *TakeoverReader) updateDict(msg []byte) {
	if len(msg) >= maxFlateWindow {
		// The whole window comes from this message's tail.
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
	// Drop the oldest bytes so the retained window is exactly maxFlateWindow.
	drop := len(r.dict) + len(msg) - maxFlateWindow
	n := copy(r.dict, r.dict[drop:]) // slide remaining tail to front (overlap-safe)
	r.dict = r.dict[:n]
	r.dict = append(r.dict, msg...)
}
