package pmd

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
	"reflect"
	"testing"
)

// noncomparableFactory is a legal value-type FlateFactory that is not
// comparable: the slice and func fields make it panic as a sync.Map key. It
// exists to exercise the non-comparable fallback in PoolFor
type noncomparableFactory struct {
	tag  []byte
	make func(level int) (FlateWriter, error)
}

func (f noncomparableFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return f.make(level)
}

func TestPoolForNonComparableFactoryNoPanic(t *testing.T) {
	f := noncomparableFactory{
		tag:  []byte("engine"),
		make: func(level int) (FlateWriter, error) { return flate.NewWriter(io.Discard, level) },
	}
	if reflect.TypeOf(f).Comparable() {
		t.Fatal("test factory is comparable; it must be non-comparable to exercise the fallback")
	}

	var p *Pool
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("PoolFor(non-comparable factory) panicked: %v", r)
			}
		}()
		p = PoolFor(f)
	}()
	if p == nil {
		t.Fatal("PoolFor(non-comparable factory) returned nil")
	}

	payload := bytes.Repeat([]byte("non-comparable engine seam "), 256)
	comp, err := p.Compress(nil, payload, flate.DefaultCompression)
	if err != nil {
		t.Fatalf("Compress via non-comparable factory: %v", err)
	}
	got, err := p.Decompress(nil, comp, len(payload)+1024)
	if err != nil {
		t.Fatalf("Decompress via non-comparable factory: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("non-comparable factory round-trip mismatch: %d vs %d bytes", len(got), len(payload))
	}
}

// dynNonComparableFactory is statically comparable - an interface field is a
// comparable type at compile time, so reflect.TypeOf(f).Comparable() reports
// true - yet a value carrying a non-hashable dynamic type (a []byte here)
// panics when the runtime hashes it as a sync.Map key. It exercises the
// recover fallback that the static reflect.Comparable check cannot cover.
type dynNonComparableFactory struct {
	stdlibFactory
	tag any
}

func TestPoolForDynamicNonComparableFactoryNoPanic(t *testing.T) {
	f := dynNonComparableFactory{tag: []byte("engine")}
	if !reflect.TypeOf(f).Comparable() {
		t.Fatal("test factory is statically non-comparable; it must be statically comparable to exercise the dynamic-hash fallback")
	}
	// sanity: proves the value really does panic when hashed as a map key,
	// which is exactly what PoolFor must survive
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("test factory did not panic as a map key; it no longer exercises the dynamic case")
			}
		}()
		m := map[any]struct{}{}
		m[f] = struct{}{}
	}()

	var p *Pool
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("PoolFor(dynamically non-comparable factory) panicked: %v", r)
			}
		}()
		p = PoolFor(f)
	}()
	if p == nil {
		t.Fatal("PoolFor(dynamically non-comparable factory) returned nil")
	}

	payload := bytes.Repeat([]byte("dynamic non-comparable seam "), 256)
	comp, err := p.Compress(nil, payload, flate.DefaultCompression)
	if err != nil {
		t.Fatalf("Compress via dynamically non-comparable factory: %v", err)
	}
	got, err := p.Decompress(nil, comp, len(payload)+1024)
	if err != nil {
		t.Fatalf("Decompress via dynamically non-comparable factory: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("dynamically non-comparable factory round-trip mismatch: %d vs %d bytes", len(got), len(payload))
	}
}

func TestPoolForComparableFactoryMemoized(t *testing.T) {
	p1 := PoolFor(fakeFactory{})
	p2 := PoolFor(fakeFactory{})
	if p1 == nil {
		t.Fatal("PoolFor(fakeFactory{}) returned nil")
	}
	if p1 != p2 {
		t.Fatal("comparable factory not memoized: PoolFor returned distinct pools for equal values")
	}
	if p1 == PoolFor(nil) {
		t.Fatal("comparable factory shares the default pool; it must get its own")
	}
}

// failingWriter fails Write or Flush on demand
type failingWriter struct {
	FlateWriter
	failWrite, failFlush bool
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.failWrite {
		return 0, errFailingWriter
	}
	return w.FlateWriter.Write(p)
}

func (w *failingWriter) Flush() error {
	if w.failFlush {
		return errFailingWriter
	}
	return w.FlateWriter.Flush()
}

var errFailingWriter = errors.New("failing writer")

type failingFactory struct {
	failWrite, failFlush bool
	made                 *int
}

func (f *failingFactory) NewFlateWriter(level int) (FlateWriter, error) {
	*f.made++
	fw, err := flate.NewWriter(io.Discard, level)
	if err != nil {
		return nil, err
	}
	return &failingWriter{FlateWriter: fw, failWrite: f.failWrite, failFlush: f.failFlush}, nil
}

func TestPoolCompressReportsWriterFailure(t *testing.T) {
	payload := bytes.Repeat([]byte("writer failure "), 64)
	for _, tc := range []struct{ write, flush bool }{{true, false}, {false, true}} {
		made := 0
		f := &failingFactory{failWrite: tc.write, failFlush: tc.flush, made: &made}
		p := PoolFor(f)
		if !p.Shared() {
			t.Fatal("pointer factory pool is not shared")
		}
		dst := []byte("prefix")
		for range 2 {
			out, err := p.Compress(dst, payload, flate.BestSpeed)
			if !errors.Is(err, errFailingWriter) {
				t.Fatalf("write=%v flush=%v: err %v", tc.write, tc.flush, err)
			}
			if string(out) != "prefix" {
				t.Fatalf("failed compression returned %q", out)
			}
		}
		// A failed writer is dropped, so each call constructs a fresh one
		if made != 2 {
			t.Fatalf("writers made = %d, want 2", made)
		}
	}
	if !PoolFor(nil).Shared() {
		t.Fatal("default pool is not shared")
	}
}
