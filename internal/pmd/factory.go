package pmd

import (
	"compress/flate"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
)

// FlateWriter is the deflate compressor pmd drives, satisfied by
// compress/flate and by drop-in engines like klauspost
type FlateWriter interface {
	Reset(dst io.Writer)
	Write(p []byte) (int, error)
	Flush() error
}

// FlateReader is the deflate decompressor pmd drives. Reset takes a dictionary
// to support permessage-deflate context takeover.
type FlateReader interface {
	io.Reader
	Reset(r io.Reader, dict []byte) error
}

// FlateFactory builds the flate writers and readers a Pool reuses, letting
// callers swap in an alternative deflate engine
type FlateFactory interface {
	NewFlateWriter(level int) (FlateWriter, error)
	NewFlateReader() FlateReader
}

type stdlibFactory struct{}

func (stdlibFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return flate.NewWriter(io.Discard, level)
}

func (stdlibFactory) NewFlateReader() FlateReader {
	// flate.NewReader's concrete type has the dictionary-aware Reset needed for
	// context takeover; assert it rather than the narrower flate.Resetter
	fr := flate.NewReader(nil)
	r, ok := fr.(FlateReader)
	if !ok {
		panic("pmd: flate.NewReader did not return a FlateReader (no dictionary-aware Reset)")
	}
	return r
}

const (
	codecShards       = 8
	codecSlotsPerCell = 8
)

type codecCell[T any] struct {
	mu  sync.Mutex
	buf [codecSlotsPerCell]T
	n   int
}

// codecPool is a lock-striped free list: a rotating counter spreads get/put
// across shards to limit contention, and each probe falls through to the next
// shard rather than blocking on an empty/full one
type codecPool[T any] struct {
	next  atomic.Uint32
	cells [codecShards]codecCell[T]
}

func (p *codecPool[T]) get() (T, bool) {
	start := p.next.Add(1)
	for i := uint32(0); i < codecShards; i++ {
		c := &p.cells[(start+i)%codecShards]
		c.mu.Lock()
		if c.n > 0 {
			c.n--
			v := c.buf[c.n]
			var zero T
			c.buf[c.n] = zero
			c.mu.Unlock()
			return v, true
		}
		c.mu.Unlock()
	}
	var zero T
	return zero, false
}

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
}

// Pool reuses flate writers and readers across messages for one FlateFactory
type Pool struct {
	f           FlateFactory
	writerPools [maxLevel - minLevel + 1]codecPool[*Writer]
	readerPool  codecPool[*Reader]
}

func newPool(f FlateFactory) *Pool { return &Pool{f: f} }

var defaultPool = newPool(stdlibFactory{})

// poolReg memoizes one Pool per distinct FlateFactory
var poolReg sync.Map

// PoolFor returns the Pool bound to f, creating it on first use; a nil factory
// maps to the stdlib-backed default pool. A comparable factory is memoized in
// poolReg so its codecs are reused across messages. A non-comparable factory (a
// legal value type with a slice, map, or func field) would panic as a sync.Map
// key, so it gets a fresh unshared pool - correctness over cross-message reuse.
func PoolFor(f FlateFactory) *Pool {
	if f == nil {
		return defaultPool
	}
	if !reflect.TypeOf(f).Comparable() {
		return newPool(f)
	}
	if v, ok := poolReg.Load(f); ok {
		return v.(*Pool)
	}
	actual, _ := poolReg.LoadOrStore(f, newPool(f))
	return actual.(*Pool)
}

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
	w.aw.buf = nil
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
	p.readerPool.put(r)
}

// Compress appends the deflated form of src to dst and returns the result
func (p *Pool) Compress(dst, src []byte, level int) ([]byte, error) {
	w, err := p.getWriter(level)
	if err != nil {
		return dst, err
	}
	out := w.Compress(dst, src)
	p.putWriter(w)
	return out, nil
}

// Decompress appends the inflated form of src to dst and returns the result.
// It fails if the output would exceed maxSize.
func (p *Pool) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	r := p.getReader()
	out, err := r.Decompress(dst, src, maxSize)
	p.putReader(r)
	return out, err
}

// Compress deflates src into dst using the stdlib-backed default pool
func Compress(dst, src []byte, level int) ([]byte, error) {
	return defaultPool.Compress(dst, src, level)
}

// Decompress inflates src into dst using the stdlib-backed default pool,
// capping the output at maxSize
func Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	return defaultPool.Decompress(dst, src, maxSize)
}
