package pmd

import (
	"bytes"
	"compress/flate"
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

func (noncomparableFactory) NewFlateReader() FlateReader {
	return flate.NewReader(nil).(FlateReader)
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
