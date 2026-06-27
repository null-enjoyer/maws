package maws

import "github.com/null-enjoyer/maws/internal/pmd"

// FlateFactory constructs the per-connection DEFLATE compressor and
// decompressor used by the permessage-deflate extension. Assign a custom
// implementation to Upgrader.FlateFactory or Dialer.FlateFactory to replace the
// standard library codec (for example with a faster cgo-backed one). When nil,
// the standard library implementation is used. It is an alias for the internal
// pmd.FlateFactory interface.
type FlateFactory = pmd.FlateFactory

// FlateWriter is the DEFLATE compressor produced by a FlateFactory. It is an
// alias for pmd.FlateWriter and consists of Reset, Write, and Flush.
type FlateWriter = pmd.FlateWriter

// FlateReader is the DEFLATE decompressor produced by a FlateFactory. It is an
// alias for pmd.FlateReader: an io.Reader plus a dictionary-aware Reset.
type FlateReader = pmd.FlateReader
