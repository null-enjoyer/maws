// Package klauspost is a copyable FlateFactory adapter for klauspost/compress
package klauspost

import (
	"io"

	kpflate "github.com/klauspost/compress/flate"
	"github.com/null-enjoyer/maws"
)

// Factory is stateless and safe to share across goroutines
type Factory struct{}

var _ maws.FlateFactory = Factory{}

// NewFlateWriter returns a writer that maws resets onto the message destination
func (Factory) NewFlateWriter(level int) (maws.FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

// NewFlateReader returns a reader that maws resets with the message and dictionary
func (Factory) NewFlateReader() maws.FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(maws.FlateReader)
	if !ok {
		panic("klauspost: flate.NewReader did not return a maws.FlateReader (no dictionary-aware Reset)")
	}
	return r
}
