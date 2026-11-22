// Package klauspost is a copyable FlateFactory adapter that compresses
// outgoing messages with klauspost/compress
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
