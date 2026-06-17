// klauspost deflate engine — the default FlateFactory (ADR-0004 seam).
//
// github.com/klauspost/compress/flate is a wire-compatible, drop-in replacement
// for stdlib compress/flate: same levels (1..9), same RFC 1951 raw-deflate output
// (valid, just tighter and faster — its level-1 fast encoder beats stdlib on both
// throughput and ratio), and the same Resetter shape context takeover depends on.
// It backs defaultPool (factory.go), so every connection compresses through it
// unless a caller supplies its own FlateFactory.
//
// This lives apart from factory.go so that file stays clean-room stdlib-only; the
// klauspost import is confined here. The codec (pmd.go / takeover.go) is unchanged
// and still drives compression only through the FlateWriter/FlateReader interfaces.
package pmd

import (
	"io"

	kpflate "github.com/klauspost/compress/flate"
)

// klauspostFactory is the default deflate engine, backed by
// github.com/klauspost/compress/flate. It is a zero-size, comparable value, so it
// maps to one shared pool set (see PoolFor).
type klauspostFactory struct{}

// NewFlateWriter returns a klauspost *flate.Writer bound to io.Discard (the codec
// Resets it onto the real destination before use). Its Reset(io.Writer)/Write/
// Flush satisfy FlateWriter directly. An invalid level returns the flate error.
func (klauspostFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

// NewFlateReader returns a klauspost flate reader as a FlateReader. Its reader is
// both an io.Reader and a flate.Resetter (Reset(io.Reader, []byte) error), so it
// satisfies FlateReader directly — the dictionary-aware Reset both the no-takeover
// and context-takeover codecs depend on.
func (klauspostFactory) NewFlateReader() FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(FlateReader)
	if !ok {
		panic("pmd: klauspost flate.NewReader did not return a FlateReader (no dictionary-aware Reset)")
	}
	return r
}
