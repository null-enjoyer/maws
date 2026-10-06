package maws

import "github.com/null-enjoyer/maws/internal/pmd"

// FlateFactory constructs reusable DEFLATE codecs for permessage-deflate. It
// provides NewFlateWriter(level) and NewFlateReader methods. maws resets and pools
// the returned codecs. A nil factory uses the standard library
type FlateFactory = pmd.FlateFactory

// FlateWriter is a resettable DEFLATE compressor produced by a FlateFactory
type FlateWriter = pmd.FlateWriter

// FlateReader is a resettable DEFLATE decompressor produced by a FlateFactory
type FlateReader = pmd.FlateReader
