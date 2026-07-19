package maws

import "github.com/null-enjoyer/maws/internal/pmd"

// FlateFactory constructs the per-connection DEFLATE codec for permessage-deflate. A nil factory uses the standard library. Alias for pmd.FlateFactory
type FlateFactory = pmd.FlateFactory

// FlateWriter is the DEFLATE compressor produced by a FlateFactory, an alias for pmd.FlateWriter
type FlateWriter = pmd.FlateWriter

// FlateReader is the DEFLATE decompressor produced by a FlateFactory, an alias for pmd.FlateReader
type FlateReader = pmd.FlateReader
