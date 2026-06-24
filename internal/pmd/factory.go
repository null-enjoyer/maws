// Pluggable deflate-engine seam.
//
// The permessage-deflate codec in pmd.go and takeover.go drives a flate
// compressor and decompressor through three small interfaces — FlateWriter,
// FlateReader and FlateFactory — instead of naming a flate package directly.
// The single in-tree engine is stdlibFactory (stdlib compress/flate, this file),
// the shipped DEFAULT, so the root module stays dependency-free. A user may
// supply any other engine through the same interface — e.g. the optional
// github.com/null-enjoyer/maws/compress/klauspost submodule, which carries the
// klauspost dependency outside the core module for callers who want a faster,
// tighter codec.
//
// When no factory is supplied the connection runs through defaultPool, the stdlib
// engine: per-level writer pools, a shared reader pool, and RFC 1951-valid output.
// A caller that wants a different engine selects it via FlateFactory.
//
// Clean-room: written from RFC 7692 and the compress/flate public godoc only.
// This file — and the whole pmd package — is stdlib-only (compress/flate, fmt,
// io, sync, sync/atomic): no third-party import remains in the root module.
package pmd

import (
	"compress/flate"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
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
// codec. It is an optional, additive hook: a nil factory (the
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

// Codec free-list (GC-surviving, sharded, fixed-count) -------------------------
//
// The per-engine codec cache is a struct of fixed slots guarded by a sync.Mutex,
// mirroring the PROVEN internal/pool/bigpool.go / midpool.go free-lists — NOT a
// sync.Pool. Rationale: a sync.Pool is cleared on EVERY GC, and the large-deflate
// echo workload (128 KiB+ messages under concurrent load) produces enough churn
// to fire a GC every few messages, so a pooled *Writer / *Reader is evicted
// before the next message reuses it. Each miss then pays a full codec rebuild —
// a fresh flate writer allocates its ~256 KiB hash/window state and a fresh reader
// its decode tables (true for stdlib compress/flate and the klauspost submodule
// alike) — which is the ~5 allocs/op residual the steady-state alloc tests cannot see
// (they never trigger GC between iterations, so the sync.Pool survived there).
// A mutex-guarded fixed-slot stack survives GC, so a warm codec is still cached
// for the next message regardless of GC rate.
//
// # Sharding (small-message contention)
//
// sync.Pool served the high-frequency small-message path lock-free
// (per-P). A single global mutex per ring would serialize that path (one
// getWriter+putWriter and one getReader+putReader per message, across the
// Engine's nShards loop goroutines all at the same level). The free-list is
// therefore sharded across codecShards mutex-guarded cells, selected round-robin
// by an atomic counter, so arrivals spread across cells instead of colliding on
// one lock. A miss (empty cell) or a full Put falls through to scan the other
// cells; in steady state a checkout finds its cell non-empty and a return finds
// it non-full on the first probe.
//
// # N-independent retention
//
// Total retained codecs per level (writers) and for readers are bounded by
// codecShards × codecSlotsPerCell, a fixed compile-time constant INDEPENDENT of
// connection count N — excess codecs are dropped on Put (left to GC). Idle
// connections pin nothing here: the no-context-takeover Compress/Decompress
// checks a codec out and returns it within one synchronous call, so a codec is
// never held across messages or by an idle conn.

const (
	// codecShards spreads the codec free-list across this many mutex-guarded
	// cells. A small power of two ≥ the per-machine GOMAXPROCS / typical shard
	// count keeps lock collisions rare on the hot small-message path.
	codecShards = 8
	// codecSlotsPerCell caps the codecs retained per cell. codecShards ×
	// codecSlotsPerCell = 64 total per writer level and 64 readers — a small
	// multiple of GOMAXPROCS for the benchmarked machines (≤ 32), enough to keep
	// every shard-loop goroutine warm while the retained codec count stays fixed
	// and N-independent. Excess codecs are dropped on Put.
	codecSlotsPerCell = 8
)

// codecCell is one mutex-guarded fixed-slot stack of pooled codecs of type T.
type codecCell[T any] struct {
	mu  sync.Mutex
	buf [codecSlotsPerCell]T
	n   int
}

// codecPool is a GC-surviving, sharded, fixed-count free-list of pooled codecs
// of type T (*Writer or *Reader). It replaces the per-engine sync.Pool while
// preserving the exact getWriter/putWriter/getReader/putReader seam.
type codecPool[T any] struct {
	next  atomic.Uint32
	cells [codecShards]codecCell[T]
}

// get returns a cached codec and true, or the zero value and false when every
// cell is empty (the cold path — the caller then builds a fresh codec).
func (p *codecPool[T]) get() (T, bool) {
	start := p.next.Add(1)
	for i := uint32(0); i < codecShards; i++ {
		c := &p.cells[(start+i)%codecShards]
		c.mu.Lock()
		if c.n > 0 {
			c.n--
			v := c.buf[c.n]
			var zero T
			c.buf[c.n] = zero // drop the slot's reference so the pool pins nothing extra
			c.mu.Unlock()
			return v, true
		}
		c.mu.Unlock()
	}
	var zero T
	return zero, false
}

// put returns a codec to the free-list. When every cell is full the codec is
// dropped (left to GC), so the retained count never exceeds codecShards ×
// codecSlotsPerCell regardless of connection count.
func (p *codecPool[T]) put(v T) {
	start := p.next.Add(1)
	for i := uint32(0); i < codecShards; i++ {
		c := &p.cells[(start+i)%codecShards]
		c.mu.Lock()
		if c.n < codecSlotsPerCell {
			c.buf[c.n] = v
			c.n++
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
	}
	// All cells full: drop v.
}

// Pool holds the per-engine reusable codec state for one FlateFactory: one
// GC-surviving codec free-list of *Writer per flate level plus one shared
// free-list of *Reader. All pooled codecs are built from the pool's factory, so
// a pool never mixes engines.
type Pool struct {
	f           FlateFactory
	writerPools [maxLevel - minLevel + 1]codecPool[*Writer]
	readerPool  codecPool[*Reader]
}

// newPool returns a Pool whose codecs are built from f.
func newPool(f FlateFactory) *Pool { return &Pool{f: f} }

// defaultPool is the process-wide pool for the DEFAULT engine — stdlib
// compress/flate (stdlibFactory, this file). It backs the package-level
// Compress/Decompress wrappers and PoolFor(nil), so an unset compression hook
// deflates through the stdlib engine and the root module stays dependency-free.
// A caller may supply any other engine via FlateFactory (e.g. the optional
// github.com/null-enjoyer/maws/compress/klauspost submodule for a faster,
// tighter codec); every engine produces valid RFC 1951 output, so the wire stays
// conformant regardless of which is selected. stdlib is the shipped in-tree
// default; the klauspost dependency lives in a separate submodule.
var defaultPool = newPool(stdlibFactory{})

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
// below gorilla's baseline. The codecPool free-lists survive GC (see above), so
// reuse holds even under the GC-heavy large-deflate echo churn.

func (p *Pool) getWriter(level int) (*Writer, error) {
	if level < minLevel || level > maxLevel {
		return nil, fmt.Errorf("pmd: invalid compression level %d (want %d..%d)", level, minLevel, maxLevel)
	}
	if w, ok := p.writerPools[level-minLevel].get(); ok {
		return w, nil
	}
	return newWriter(p.f, level)
}

func (p *Pool) putWriter(w *Writer) {
	w.aw.buf = nil // no context takeover: never pin the caller's destination buffer
	p.writerPools[w.level-minLevel].put(w)
}

func (p *Pool) getReader() *Reader {
	if r, ok := p.readerPool.get(); ok {
		return r
	}
	return newReader(p.f)
}

func (p *Pool) putReader(r *Reader) {
	r.tr.reset(nil)
	r.br.Reset(nil) // drop the src‖tail backing array so a pooled Reader pins no buffer
	p.readerPool.put(r)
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
