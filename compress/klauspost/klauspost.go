package klauspost

import (
	"io"

	kpflate "github.com/klauspost/compress/flate"
	"github.com/null-enjoyer/maws"
)

type Factory struct{}

var _ maws.FlateFactory = Factory{}

func (Factory) NewFlateWriter(level int) (maws.FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

func (Factory) NewFlateReader() maws.FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(maws.FlateReader)
	if !ok {
		panic("klauspost: flate.NewReader did not return a maws.FlateReader (no dictionary-aware Reset)")
	}
	return r
}
