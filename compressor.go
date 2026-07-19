package maws

import "github.com/null-enjoyer/maws/internal/pmd"

// FlateFactory constructs the per-connection DEFLATE compressor and decompressor
// for permessage-deflate. Assign a custom implementation to Upgrader.FlateFactory
// or Dialer.FlateFactory to replace the standard library codec. A nil factory uses
// the standard library. It is an alias for pmd.FlateFactory
type FlateFactory = pmd.FlateFactory

// FlateWriter is the DEFLATE compressor produced by a FlateFactory (Reset, Write,
// Flush). It is an alias for pmd.FlateWriter
type FlateWriter = pmd.FlateWriter

// FlateReader is the DEFLATE decompressor produced by a FlateFactory (an io.Reader
// plus a dictionary-aware Reset). It is an alias for pmd.FlateReader
type FlateReader = pmd.FlateReader
