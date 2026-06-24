package klauspost

import (
	"io"

	kpflate "github.com/klauspost/compress/flate"
	ws "github.com/null-enjoyer/maws"
)

type Factory struct{}

var _ ws.FlateFactory = Factory{}

func (Factory) NewFlateWriter(level int) (ws.FlateWriter, error) {
	return kpflate.NewWriter(io.Discard, level)
}

func (Factory) NewFlateReader() ws.FlateReader {
	fr := kpflate.NewReader(nil)
	r, ok := fr.(ws.FlateReader)
	if !ok {
		panic("klauspost: flate.NewReader did not return a ws.FlateReader (no dictionary-aware Reset)")
	}
	return r
}
