package klauspost

import (
	"bytes"
	stdflate "compress/flate"
	"io"
	"testing"

	"github.com/null-enjoyer/maws"
	"github.com/null-enjoyer/maws/internal/pmd"
)

var _ maws.FlateFactory = Factory{}

func deflate(t *testing.T, payload []byte, level int) []byte {
	t.Helper()
	w, err := Factory{}.NewFlateWriter(level)
	if err != nil {
		t.Fatalf("NewFlateWriter(%d): %v", level, err)
	}
	var buf bytes.Buffer
	w.Reset(&buf)
	if _, err := w.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if !bytes.HasSuffix(buf.Bytes(), []byte{0x00, 0x00, 0xff, 0xff}) {
		t.Fatalf("Flush output does not end with the 00 00 FF FF sync-flush marker: % x", buf.Bytes())
	}
	return buf.Bytes()
}

func inflateAll(t *testing.T, r io.Reader) []byte {
	t.Helper()
	got, err := io.ReadAll(r)
	if err != nil && err != io.ErrUnexpectedEOF {
		t.Fatalf("inflate: %v", err)
	}
	return got
}

func TestFactoryRoundTrip(t *testing.T) {
	cases := [][]byte{
		{},
		[]byte("hello permessage-deflate"),
		bytes.Repeat([]byte("the quick brown fox "), 2000),
		incompressible(64 * 1024),
	}
	for _, level := range []int{stdflate.BestSpeed, stdflate.DefaultCompression, stdflate.BestCompression} {
		for _, payload := range cases {
			stream := deflate(t, payload, level)

			fr := Factory{}.NewFlateReader()
			if err := fr.Reset(bytes.NewReader(stream), nil); err != nil {
				t.Fatalf("FlateReader.Reset: %v", err)
			}
			got := inflateAll(t, fr)
			if !bytes.Equal(got, payload) {
				t.Fatalf("level=%d: round-trip mismatch: got %d bytes, want %d", level, len(got), len(payload))
			}
		}
	}
}

func TestFactoryWireCompatibleWithStdlib(t *testing.T) {
	payload := bytes.Repeat([]byte("cross-engine wire compatibility "), 1000)
	stream := deflate(t, payload, stdflate.DefaultCompression)

	got := inflateAll(t, stdflate.NewReader(bytes.NewReader(stream)))
	if !bytes.Equal(got, payload) {
		t.Fatalf("stdlib could not inflate klauspost output: got %d bytes, want %d", len(got), len(payload))
	}
}

func TestPMDBoundaryValidation(t *testing.T) {
	pool := pmd.PoolFor(Factory{})
	for _, level := range []int{stdflate.NoCompression, stdflate.HuffmanOnly, stdflate.BestSpeed, stdflate.DefaultCompression, stdflate.BestCompression} {
		for _, payload := range [][]byte{nil, []byte("Hello"), bytes.Repeat([]byte("dynamic Huffman dictionary "), 300), incompressible(64 * 1024)} {
			body, err := pool.Compress(nil, payload, level)
			if err != nil {
				t.Fatal(err)
			}
			got, err := pool.Decompress(nil, body, len(payload)+1)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("level=%d size=%d: got %d bytes, err=%v", level, len(payload), len(got), err)
			}
		}
	}
	for _, body := range [][]byte{
		{0, 10, 0, 245, 255, 'A'},
		{0, 5, 0, 250, 255, 'A'},
		{1, 5, 0, 250, 255, 'A'},
		{0xf2, 0x48, 0xcd, 0xc9},
	} {
		got, err := pool.Decompress(nil, body, 1024)
		if err == nil || len(got) != 0 {
			t.Fatalf("accepted truncated %x: got %x, err=%v", body, got, err)
		}
	}
	final := []byte{0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00}
	body := append(append(append([]byte(nil), final...), final...), 0)
	got, err := pool.Decompress(nil, body, 10)
	if err != nil || string(got) != "HelloHello" {
		t.Fatalf("BFINAL blocks: got %q, err=%v", got, err)
	}
}

func TestPMDTakeoverAfterMalformedMessage(t *testing.T) {
	pool := pmd.PoolFor(Factory{})
	w, err := pool.NewTakeoverWriter(stdflate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	r := pool.NewTakeoverReader()
	payload := bytes.Repeat([]byte("retained dictionary "), 300)
	first := w.Compress(nil, payload)
	got, err := r.Decompress(nil, first, len(payload))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("first: got %d bytes, err=%v", len(got), err)
	}
	if _, err := r.Decompress(nil, []byte{0, 5, 0, 250, 255, 'A'}, 1024); err == nil {
		t.Fatal("accepted truncated message")
	}
	next := w.Compress(nil, payload)
	got, err = r.Decompress(nil, next, len(payload))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("after malformed message: got %d bytes, err=%v", len(got), err)
	}
}

func TestNewFlateWriterRejectsInvalidLevel(t *testing.T) {
	if _, err := (Factory{}).NewFlateWriter(99); err == nil {
		t.Fatal("NewFlateWriter(99) returned nil error for an invalid level")
	}
}

func incompressible(n int) []byte {
	b := make([]byte, n)
	x := uint64(0x9e3779b97f4a7c15)
	for i := range b {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = byte(x)
	}
	return b
}
