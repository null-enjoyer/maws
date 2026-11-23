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

// FlateFactory builds the flate writers a Pool reuses for outgoing messages.
// Incoming messages always use the built-in inflater.
type FlateFactory interface {
	NewFlateWriter(level int) (FlateWriter, error)
}

type stdlibFactory struct{}

func (stdlibFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return flate.NewWriter(io.Discard, level)
}

// flateReader is the compress/flate decompressor behind the scan path. Reset
// takes a dictionary for context takeover.
type flateReader interface {
	io.Reader
	Reset(r io.Reader, dict []byte) error
}

func newFlateReader() flateReader {
	return flate.NewReader(nil).(flateReader)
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
// across shards, and each probe falls through rather than block on a full one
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

// Pool reuses flate writers across messages for one FlateFactory
type Pool struct {
	f           FlateFactory
	shared      bool // every connection configured with f resolves to this Pool
	writerPools [maxLevel - minLevel + 1]codecPool[*Writer]
}

// readerPool is shared by every Pool because readers do not depend on the factory
var readerPool codecPool[*Reader]

func newPool(f FlateFactory) *Pool { return &Pool{f: f} }

var defaultPool = &Pool{f: stdlibFactory{}, shared: true}

// poolReg memoizes one Pool per distinct FlateFactory
var poolReg sync.Map

// PoolFor returns the Pool bound to f, creating it on first use. A nil factory
// maps to the default pool. A comparable factory is memoized in poolReg. A
// non-comparable one, or one that panics when the runtime hashes it as a map key
// (caught by loadPool), gets a fresh unshared pool.
func PoolFor(f FlateFactory) *Pool {
	if f == nil {
		return defaultPool
	}
	if !reflect.TypeOf(f).Comparable() {
		return newPool(f)
	}
	if p, hashable := loadPool(f); hashable {
		if p != nil {
			return p
		}
		// A successful probe already hashed f without panicking, so the store
		// below cannot panic either
		actual, _ := poolReg.LoadOrStore(f, &Pool{f: f, shared: true})
		return actual.(*Pool)
	}
	return newPool(f)
}

// loadPool probes poolReg for f. The recover reports hashable=false if hashing f
// as a map key panics (a comparable type can still be unhashable at runtime). A
// hit returns the memoized pool, a miss returns (nil, true).
func loadPool(f FlateFactory) (p *Pool, hashable bool) {
	hashable = true
	defer func() {
		if recover() != nil {
			p, hashable = nil, false
		}
	}()
	if v, ok := poolReg.Load(f); ok {
		return v.(*Pool), true
	}
	return nil, true
}

// Shared reports whether p is the one Pool for its factory. A non-comparable
// factory gets a separate Pool on every PoolFor call.
func (p *Pool) Shared() bool { return p.shared }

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

func getReader() *Reader {
	if r, ok := readerPool.get(); ok {
		return r
	}
	return newReader()
}

func putReader(r *Reader) {
	r.tr.reset(nil)
	readerPool.put(r)
}

// Compress appends the deflated form of src to dst and returns the result. A
// writer whose Write or Flush fails is dropped, not pooled.
func (p *Pool) Compress(dst, src []byte, level int) ([]byte, error) {
	w, err := p.getWriter(level)
	if err != nil {
		return dst, err
	}
	out, err := w.compress(dst, src)
	if err != nil {
		w.aw.buf = nil
		return dst, err
	}
	p.putWriter(w)
	return out, nil
}

// Decompress appends the inflated form of src to dst and returns the result,
// failing if the output would exceed maxSize. It uses the built-in inflater
// whatever the factory.
func (p *Pool) Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	r := getReader()
	out, err := r.Decompress(dst, src, maxSize)
	putReader(r)
	return out, err
}

// Compress deflates src into dst using the stdlib-backed default pool
func Compress(dst, src []byte, level int) ([]byte, error) {
	return defaultPool.Compress(dst, src, level)
}

// Decompress inflates src into dst with a pooled Reader, capping the output at
// maxSize
func Decompress(dst, src []byte, maxSize int) ([]byte, error) {
	return defaultPool.Decompress(dst, src, maxSize)
}
