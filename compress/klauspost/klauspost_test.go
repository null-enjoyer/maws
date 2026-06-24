package klauspost

import (
	"bytes"
	stdflate "compress/flate"
	"io"
	"testing"

	ws "github.com/null-enjoyer/maws"
)

// compile-time guard: Factory satisfies the ws.FlateFactory seam exactly as the
// Upgrader/Dialer/EngineOptions FlateFactory field requires.
var _ ws.FlateFactory = Factory{}

// deflate runs payload through a Factory FlateWriter and returns the raw,
// sync-flush-terminated DEFLATE stream (the engine's wire output).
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

// inflateAll drains an io.Reader fed a sync-flush-terminated stream; the trailing
// non-final block surfaces as ErrUnexpectedEOF after the full payload, which is
// the expected terminal condition (RFC 7692 §7.2.1).
func inflateAll(t *testing.T, r io.Reader) []byte {
	t.Helper()
	got, err := io.ReadAll(r)
	if err != nil && err != io.ErrUnexpectedEOF {
		t.Fatalf("inflate: %v", err)
	}
	return got
}

// TestFactoryRoundTrip compresses then decompresses through the klauspost engine
// and recovers the byte-identical payload across sizes and levels.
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

// TestFactoryWireCompatibleWithStdlib proves the klauspost engine emits a
// wire-compatible RFC 1951 stream: output produced by the klauspost writer
// inflates correctly through stdlib compress/flate (so a peer using any conformant
// inflater — including maws's stdlib default — decodes it).
func TestFactoryWireCompatibleWithStdlib(t *testing.T) {
	payload := bytes.Repeat([]byte("cross-engine wire compatibility "), 1000)
	stream := deflate(t, payload, stdflate.DefaultCompression)

	got := inflateAll(t, stdflate.NewReader(bytes.NewReader(stream)))
	if !bytes.Equal(got, payload) {
		t.Fatalf("stdlib could not inflate klauspost output: got %d bytes, want %d", len(got), len(payload))
	}
}

// TestNewFlateWriterRejectsInvalidLevel mirrors the seam's level-error contract.
func TestNewFlateWriterRejectsInvalidLevel(t *testing.T) {
	if _, err := (Factory{}).NewFlateWriter(99); err == nil {
		t.Fatal("NewFlateWriter(99) returned nil error for an invalid level")
	}
}

// incompressible returns n deterministic pseudo-random bytes so deflate emits
// STORED blocks (an incompressible corpus that still must round-trip exactly).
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
