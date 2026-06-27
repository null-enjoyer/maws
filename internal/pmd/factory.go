package pmd

import (
	"compress/flate"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

type FlateWriter interface {
	Reset(dst io.Writer)
	Write(p []byte) (int, error)
	Flush() error
}

type FlateReader interface {
	io.Reader
	Reset(r io.Reader, dict []byte) error
}

type FlateFactory interface {
	NewFlateWriter(level int) (FlateWriter, error)
	NewFlateReader() FlateReader
}

type stdlibFactory struct{}

func (stdlibFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return flate.NewWriter(io.Discard, level)
}

func (stdlibFactory) NewFlateReader() FlateReader {
	// flate.NewReader's concrete type implements the dictionary-aware
	// Reset(io.Reader, []byte) needed for context takeover; assert it rather
	// than the narrower flate.Resetter.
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
// across shards to limit mutex contention, and each shard probes the others so
// an empty/full shard falls through instead of blocking.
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

type Pool struct {
	f           FlateFactory
	writerPools [maxLevel - minLevel + 1]codecPool[*Writer]
	readerPool  codecPool[*Reader]
}

func newPool(f FlateFactory) *Pool { return &Pool{f: f} }

var defaultPool = newPool(stdlibFactory{})

// poolReg memoizes one Pool per distinct FlateFactory so callers sharing a
// factory share its pooled codecs.
var poolReg sync.Map

// PoolFor returns the Pool bound to f, creating it on first use; a nil factory
// maps to the stdlib-backed default pool.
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
	r.br.Reset(nil)
	p.readerPool.put(r)
}

func (p *Pool) Compress(dst, src []byte, level int) ([]byte, error) {
	w, err := p.getWriter(level)
	if err != nil {
		return dst, err
	}
	out := w.Compress(dst, src)
	p.putWriter(w)
	return out, nil
}

func (p *Pool) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	r := p.getReader()
	out, err := r.Decompress(dst, src, maxSize)
	p.putReader(r)
	return out, err
}

func Compress(dst, src []byte, level int) ([]byte, error) {
	return defaultPool.Compress(dst, src, level)
}

func Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	return defaultPool.Decompress(dst, src, maxSize)
}
