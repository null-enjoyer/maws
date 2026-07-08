// Package klauspost provides an opt-in, faster deflate engine for maws backed
// by github.com/klauspost/compress/flate instead of the standard library's
// compress/flate.
//
// It plugs into maws through the FlateFactory seam: pass a Factory where maws
// accepts a maws.FlateFactory to have permessage-deflate use this engine. The wire
// output is valid RFC 1951 deflate, so streams interoperate with any conforming
// peer (including the standard library), and vice versa.
//
// This is a separate Go module so that programs which do not need it incur no
// dependency on github.com/klauspost/compress.
package klauspost

import (
	"io"

	kpflate "github.com/klauspost/compress/flate"
	"github.com/null-enjoyer/maws"
)

// Factory is a maws.FlateFactory implementation that creates deflate readers and
// writers from github.com/klauspost/compress/flate. It is stateless; the zero
// value is ready to use and safe to share across goroutines.
type Factory struct{}

var _ maws.FlateFactory = Factory{}

// NewFlateWriter returns a deflate writer at the given level (same constants as
// compress/flate); an invalid level yields an error. The writer targets io.Discard
// until the caller Resets it onto the real destination.
func (Factory) NewFlateWriter(level int) (maws.FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

// NewFlateReader returns a deflate reader with a nil source; callers must Reset it
// onto a reader (and optional dictionary) before use. It panics if the underlying
// reader lacks the dictionary-aware Reset that context takeover depends on.
func (Factory) NewFlateReader() maws.FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(maws.FlateReader)
	if !ok {
		panic("klauspost: flate.NewReader did not return a maws.FlateReader (no dictionary-aware Reset)")
	}
	return r
}
