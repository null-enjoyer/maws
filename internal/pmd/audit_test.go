package pmd

import (
	"bytes"
	"compress/flate"
	"io"
	"testing"
	"time"
)

// zeroFlateReader always reports a zero-length read with a nil error, the
// pathological engine behavior the zero-progress guard must terminate
type zeroFlateReader struct{}

func (zeroFlateReader) Read([]byte) (int, error)      { return 0, nil }
func (zeroFlateReader) Reset(io.Reader, []byte) error { return nil }

type zeroFactory struct{}

func (zeroFactory) NewFlateWriter(int) (FlateWriter, error) { return nil, nil }
func (zeroFactory) NewFlateReader() FlateReader             { return zeroFlateReader{} }

func TestInflateLoopZeroProgressTerminates(t *testing.T) {
	cases := []struct {
		name string
		dst  []byte
	}{
		{"empty_dst_probe_branch", nil},
		{"spare_cap_read_branch", make([]byte, 0, 32)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newReader(zeroFactory{})
			done := make(chan error, 1)
			go func() {
				_, err := r.Decompress(tc.dst, []byte{0x01, 0x02}, 1<<20)
				done <- err
			}()
			select {
			case err := <-done:
				if err != errNoProgress {
					t.Fatalf("err = %v, want errNoProgress", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Decompress spun forever on a zero-progress reader")
			}
		})
	}
}

func TestDecompressDoesNotMutateSrcSpareCapacity(t *testing.T) {
	payload := bytes.Repeat([]byte("permessage-deflate "), 64)
	comp, err := Compress(nil, payload, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	// Give src spare capacity and plant sentinels in the bytes past len(src);
	// a read-only Decompress must not touch them
	const spare = 8
	buf := make([]byte, len(comp)+spare)
	copy(buf, comp)
	for i := len(comp); i < len(buf); i++ {
		buf[i] = 0xAB
	}
	src := buf[:len(comp)]

	got, err := Decompress(nil, src, len(payload)+16)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("round-trip mismatch: got %d bytes want %d", len(got), len(payload))
	}
	for i := len(comp); i < len(buf); i++ {
		if buf[i] != 0xAB {
			t.Fatalf("Decompress wrote into src spare capacity at index %d: %#x", i, buf[i])
		}
	}
}

func TestTakeoverReaderResetClearsDict(t *testing.T) {
	m0 := bytes.Repeat([]byte("shared window ABCDEFGH "), 100)
	m1 := bytes.Repeat([]byte("shared window ABCDEFGH "), 100)
	bodies := compressSeqTakeover(t, flate.DefaultCompression, m0, m1)

	r := NewTakeoverReader()
	if _, err := r.Decompress(nil, bodies[0], 1<<20); err != nil {
		t.Fatalf("msg0: %v", err)
	}
	if len(r.dict) == 0 {
		t.Fatal("dict not populated after msg0")
	}

	r.Reset()
	if len(r.dict) != 0 {
		t.Fatalf("Reset left dict len=%d", len(r.dict))
	}

	// bodies[1] back-references msg0's window; after Reset that history is gone,
	// so it must not decode cleanly to m1
	got, err := r.Decompress(nil, bodies[1], 1<<20)
	if err == nil && bytes.Equal(got, m1) {
		t.Fatal("Reset did not clear the takeover dictionary; stale history leaked")
	}

	// A fresh standalone stream still decodes correctly on the reused reader
	r.Reset()
	m2 := bytes.Repeat([]byte("independent content "), 50)
	body2 := compressSeqTakeover(t, flate.DefaultCompression, m2)[0]
	got2, err := r.Decompress(nil, body2, 1<<20)
	if err != nil || !bytes.Equal(got2, m2) {
		t.Fatalf("standalone decode after reset failed: err=%v equal=%v", err, bytes.Equal(got2, m2))
	}
}

func TestTakeoverWriterResetClearsHistory(t *testing.T) {
	w, err := NewTakeoverWriter(flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	a := bytes.Repeat([]byte("aaaaAAAA"), 500)
	w.Compress(nil, a)
	w.Reset()

	fresh, err := NewTakeoverWriter(flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	b := bytes.Repeat([]byte("bbbbBBBB"), 500)
	afterReset := append([]byte(nil), w.Compress(nil, b)...)
	freshFirst := append([]byte(nil), fresh.Compress(nil, b)...)
	if !bytes.Equal(afterReset, freshFirst) {
		t.Fatal("writer after Reset did not emit a standalone first message")
	}
}
