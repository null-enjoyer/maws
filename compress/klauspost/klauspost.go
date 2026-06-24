// Package klauspost provides an optional permessage-deflate engine for maws
// backed by github.com/klauspost/compress/flate.
//
// The maws root module is dependency-free and defaults to stdlib
// compress/flate. This submodule lives outside that module so the klauspost
// dependency is opt-in: import it ONLY if you want a faster, tighter deflate
// engine. github.com/klauspost/compress/flate is a wire-compatible drop-in for
// stdlib compress/flate — same levels (1..9), same RFC 1951 raw-deflate output
// (valid, just tighter), same dictionary-aware Resetter — so it changes nothing
// observable on the wire, only throughput and ratio.
//
// Plug it in through the FlateFactory seam exposed by package ws:
//
//	import (
//		ws "github.com/null-enjoyer/maws"
//		"github.com/null-enjoyer/maws/compress/klauspost"
//	)
//
//	up := ws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
//
// The same Factory works on ws.Dialer and (via the embedded Upgrader) on
// ws.EngineOptions.
package klauspost

import (
	"io"

	kpflate "github.com/klauspost/compress/flate"
	ws "github.com/null-enjoyer/maws"
)

// Factory is a ws.FlateFactory backed by github.com/klauspost/compress/flate. It
// is a zero-size, comparable value, so every connection configured with a
// Factory{} shares one process-wide codec pool set (ws.PoolFor keys on the factory
// value). Use it as:
//
//	ws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
type Factory struct{}

// compile-time guard: Factory satisfies the ws.FlateFactory seam.
var _ ws.FlateFactory = Factory{}

// NewFlateWriter returns a klauspost *flate.Writer bound to io.Discard (the codec
// Resets it onto the real destination before use). Its Reset(io.Writer)/Write/
// Flush satisfy ws.FlateWriter directly. An invalid level returns the flate error.
func (Factory) NewFlateWriter(level int) (ws.FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

// NewFlateReader returns a klauspost flate reader as a ws.FlateReader. Its reader
// is both an io.Reader and a flate.Resetter (Reset(io.Reader, []byte) error), so
// it satisfies ws.FlateReader directly — the dictionary-aware Reset both the
// no-takeover and context-takeover codecs depend on.
func (Factory) NewFlateReader() ws.FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(ws.FlateReader)
	if !ok {
		panic("klauspost: flate.NewReader did not return a ws.FlateReader (no dictionary-aware Reset)")
	}
	return r
}
