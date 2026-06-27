// Package klauspost provides an opt-in, faster deflate engine for maws backed
// by github.com/klauspost/compress/flate instead of the standard library's
// compress/flate.
//
// It plugs into maws through the FlateFactory seam: construct a Factory and pass
// it where maws accepts a maws.FlateFactory to have permessage-deflate use this
// engine for all compression and decompression. The wire output is byte-for-byte
// valid RFC 1951 deflate, so streams produced here interoperate with any
// conforming peer (including ones using the standard library), and vice versa.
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

// Compile-time assertion that Factory satisfies the maws.FlateFactory interface.
var _ maws.FlateFactory = Factory{}

// NewFlateWriter returns a deflate writer compressing at the given level (the
// same level constants as the standard library's compress/flate). An invalid
// level yields a non-nil error. The writer is created targeting io.Discard;
// callers are expected to Reset it onto the real destination before writing.
func (Factory) NewFlateWriter(level int) (maws.FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

// NewFlateReader returns a deflate reader. It is created with a nil source;
// callers must Reset it onto a reader (and optional dictionary) before use.
//
// It panics if the underlying reader does not implement maws.FlateReader, which
// requires the dictionary-aware Reset(r io.Reader, dict []byte) error method
// that permessage-deflate context takeover depends on.
func (Factory) NewFlateReader() maws.FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(maws.FlateReader)
	if !ok {
		panic("klauspost: flate.NewReader did not return a maws.FlateReader (no dictionary-aware Reset)")
	}
	return r
}
