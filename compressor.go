package maws

import "github.com/null-enjoyer/maws/internal/pmd"

// FlateFactory constructs reusable compressors for outgoing permessage-deflate
// messages. Incoming messages are always decoded by maws's built-in strict
// inflater, whatever the factory.
// Its methods may be called concurrently and must return independent codecs.
// Compression must finish in memory without blocking and must not write to
// connections: a [PreparedMessage] compresses once while other connections wait.
// maws resets and pools the codecs, using each instance exclusively, and does
// not call Close on them. A nil factory selects [compress/flate].
//
// The factory contract is:
//
//	interface {
//		NewFlateWriter(level int) (FlateWriter, error)
//	}
//
// NewFlateWriter accepts [compress/flate] compression levels and returns a
// non-nil [FlateWriter] on success. The writer receives Reset before use.
type FlateFactory = pmd.FlateFactory

// FlateWriter compresses raw DEFLATE data and supports reuse through Reset.
// Flush must emit a sync-flush marker (00 00 ff ff) without ending the stream.
// Write and Flush must succeed with the in-memory destination supplied by maws.
//
//	interface {
//		Reset(dst io.Writer)
//		Write(p []byte) (int, error)
//		Flush() error
//	}
//
// Reset discards compression history and switches the output to dst
type FlateWriter = pmd.FlateWriter
