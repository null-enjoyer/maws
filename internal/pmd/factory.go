// Pluggable deflate-engine seam (ADR-0004 / SPEC §6).
//
// The permessage-deflate codec in pmd.go and takeover.go drives a flate
// compressor and decompressor through three small interfaces — FlateWriter,
// FlateReader and FlateFactory — instead of naming a flate package directly.
// Two in-tree engines satisfy the seam: klauspostFactory (klauspost.go, the
// shipped DEFAULT) and stdlibFactory (stdlib compress/flate, this file). A user
// may supply any other engine through the same interface.
//
// When no factory is supplied the connection runs through defaultPool, which is
// the klauspost engine: same per-level writer pools, same shared reader pool, and
// RFC 1951-valid output — faster and tighter than stdlib at the same level, so the
// gorilla drop-in contract holds on the wire while throughput improves. A caller
// that explicitly wants stdlib (or its own engine) selects it via FlateFactory.
//
// Clean-room: written from RFC 7692 and the compress/flate public godoc only.
// This file is stdlib-only (compress/flate, fmt, io, sync); the klauspost import
// is confined to klauspost.go.
package pmd

import (
	"compress/flate"
	"fmt"
	"io"
	"sync"
)

// FlateWriter is the deflate-compressor shape the codec drives: it is bound to a
// destination io.Writer with Reset, fed message bytes with Write, and terminated
// per message with a sync-flushing Flush (RFC 7692 §7.2.1). Close is never
// called. A *flate.Writer satisfies it, as does a github.com/klauspost/compress
// flate writer.
type FlateWriter interface {
	// Reset rebinds the compressor to dst, discarding any pending output. For the
	// no-context-takeover codec it is called per message to clear the dictionary;
	// for the context-takeover codec it is called once to bind the destination.
	Reset(dst io.Writer)
	// Write compresses p, appending to the bound destination.
	Write(p []byte) (int, error)
	// Flush emits a sync flush (an empty stored block ending 0x00 0x00 0xFF 0xFF)
	// without terminating the stream, marking a message boundary.
	Flush() error
}

// FlateReader is the deflate-decompressor shape the codec drives: an io.Reader
// whose Reset rebinds it to a new source with an optional preset dictionary
// (stdlib flate.Resetter's signature, which context takeover depends on). The
// reader produced by flate.NewReader satisfies it, as does a klauspost reader.
type FlateReader interface {
	io.Reader
	// Reset rebinds the inflater to r and presets its dictionary to dict (nil for
	// no context takeover; the carried 32 KiB window for context takeover).
	Reset(r io.Reader, dict []byte) error
}

// FlateFactory supplies the deflate engine for a connection's permessage-deflate
// codec. It is the optional, additive hook of ADR-0004: a nil factory (the
// default) selects the in-tree stdlib engine; a user-supplied factory selects a
// faster engine. The factory has NO say in negotiation or safety — it only
// produces raw deflate bytes, strictly below the §4 window-bits decline and the
// §5 cap/validation logic, so every compression behavior is preserved for any
// engine. Implementations must be comparable (typically a zero-size struct) so a
// single instance maps to one shared, process-wide pool set (see PoolFor).
type FlateFactory interface {
	// NewFlateWriter returns a FlateWriter at the given flate level, or an error
	// if the level is rejected by the engine.
	NewFlateWriter(level int) (FlateWriter, error)
	// NewFlateReader returns a fresh FlateReader (Reset-reused per message by the
	// codec). It must not fail: any engine's reader is dictionary-resettable.
	NewFlateReader() FlateReader
}

// stdlibFactory is the default deflate engine, backed by stdlib compress/flate.
// It is a zero-size, comparable value, so it maps to one shared pool set.
type stdlibFactory struct{}

// NewFlateWriter returns a stdlib *flate.Writer bound to io.Discard (the codec
// Resets it onto the real destination before use). An invalid level returns the
// flate error, exactly as before the seam.
func (stdlibFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return flate.NewWriter(io.Discard, level)
}

// NewFlateReader returns a stdlib flate reader as a FlateReader. compress/flate's
// reader is both an io.Reader and a flate.Resetter (Reset(io.Reader, []byte)
// error), so it satisfies FlateReader directly.
func (stdlibFactory) NewFlateReader() FlateReader {
	fr := flate.NewReader(nil)
	r, ok := fr.(FlateReader)
	if !ok {
		// Invariant A1 (validated by TestFlateResetterSupportsDictionary):
		// compress/flate's reader implements flate.Resetter with a preset-
		// dictionary Reset, which both no-takeover and context-takeover depend on.
		panic("pmd: flate.NewReader did not return a FlateReader (no dictionary-aware Reset)")
	}
	return r
}

// Pool holds the per-engine reusable codec state for one FlateFactory: one
// sync.Pool of *Writer per flate level plus one shared sync.Pool of *Reader. All
// pooled codecs are built from the pool's factory, so a pool never mixes engines.
type Pool struct {
	f           FlateFactory
	writerPools [maxLevel - minLevel + 1]sync.Pool
	readerPool  sync.Pool
}

// newPool returns a Pool whose codecs are built from f.
func newPool(f FlateFactory) *Pool { return &Pool{f: f} }

// defaultPool is the process-wide pool for the DEFAULT engine — klauspost
// (klauspost.go), a faster, tighter, wire-compatible drop-in for stdlib flate at
// the same levels. It backs the package-level Compress/Decompress wrappers and
// PoolFor(nil), so an unset compression hook deflates through klauspost. The
// stdlib engine remains available as an explicit FlateFactory (stdlibFactory) for
// callers that want it; both produce valid RFC 1951 output, so the wire stays
// conformant. Decision: ADR-0004 makes klauspost the shipped default (the core
// module takes the klauspost dependency); a caller may still supply any engine.
var defaultPool = newPool(klauspostFactory{})

// poolReg maps a comparable FlateFactory value to its shared *Pool, so every
// connection using the same engine shares one pool set (correct pooling for any
// engine — Decision 3). Keyed by the factory value itself.
var poolReg sync.Map // FlateFactory -> *Pool

// PoolFor returns the shared *Pool for f. A nil factory maps to the stdlib
// defaultPool. Otherwise the registry is consulted (LoadOrStore) so the same
// factory value always yields the same pool, process-wide. f must be comparable.
func PoolFor(f FlateFactory) *Pool {
	if f == nil {
		return defaultPool
	}
	if v, ok := poolReg.Load(f); ok {
		return v.(*Pool)
	}
	actual, _ := poolReg.LoadOrStore(f, newPool(f))
	return actual.(*Pool)
}

// --- Pooled codec lifecycle (no context takeover) ----------------------------
//
// flate.Writer is per-level state; flate.Reader has no level. Writers are pooled
// per level; readers share one pool. Reset-reuse keeps per-message allocations
// below gorilla's baseline.

func (p *Pool) getWriter(level int) (*Writer, error) {
	if level < minLevel || level > maxLevel {
		return nil, fmt.Errorf("pmd: invalid compression level %d (want %d..%d)", level, minLevel, maxLevel)
	}
	pl := &p.writerPools[level-minLevel]
	if v := pl.Get(); v != nil {
		return v.(*Writer), nil
	}
	return newWriter(p.f, level)
}

func (p *Pool) putWriter(w *Writer) {
	w.aw.buf = nil
	p.writerPools[w.level-minLevel].Put(w)
}

func (p *Pool) getReader() *Reader {
	if v := p.readerPool.Get(); v != nil {
		return v.(*Reader)
	}
	return newReader(p.f)
}

func (p *Pool) putReader(r *Reader) {
	r.tr.reset(nil)
	r.br.Reset(nil) // drop the src‖tail backing array so a pooled Reader pins no buffer
	p.readerPool.Put(r)
}

// Compress compresses src at the given level using a pooled Writer built from the
// pool's engine and appends the permessage-deflate body to dst. See
// Writer.Compress for the format.
func (p *Pool) Compress(dst, src []byte, level int) ([]byte, error) {
	w, err := p.getWriter(level)
	if err != nil {
		return dst, err
	}
	out := w.Compress(dst, src)
	p.putWriter(w)
	return out, nil
}

// Decompress inflates a permessage-deflate body using a pooled Reader built from
// the pool's engine, appending to dst with the maxSize cap. See Reader.Decompress.
func (p *Pool) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	r := p.getReader()
	out, err := r.Decompress(dst, src, maxSize)
	p.putReader(r)
	return out, err
}

// Compress is the back-compat package-level wrapper over the stdlib defaultPool.
func Compress(dst, src []byte, level int) ([]byte, error) {
	return defaultPool.Compress(dst, src, level)
}

// Decompress is the back-compat package-level wrapper over the stdlib defaultPool.
func Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	return defaultPool.Decompress(dst, src, maxSize)
}
