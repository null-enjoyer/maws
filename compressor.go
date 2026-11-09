package maws

import "github.com/null-enjoyer/maws/internal/pmd"

// FlateFactory constructs reusable codecs for permessage-deflate.
// Its methods may be called concurrently and must return independent codecs.
// maws resets and pools the codecs, using each instance exclusively, and does
// not call Close on them. A nil factory selects [compress/flate].
//
// The factory contract is:
//
//	interface {
//		NewFlateWriter(level int) (FlateWriter, error)
//		NewFlateReader() FlateReader
//	}
//
// NewFlateWriter accepts [compress/flate] compression levels and returns a
// non-nil [FlateWriter] on success. NewFlateReader returns a non-nil [FlateReader].
// Both codecs receive Reset before use.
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

// FlateReader decompresses raw DEFLATE data and supports reuse through Reset.
// Reset must replace the input and honor dict as the initial dictionary.
// A nil dictionary starts an independent stream.
//
//	interface {
//		Read(p []byte) (int, error)
//		Reset(r io.Reader, dict []byte) error
//	}
//
// Read follows [io.Reader], including returning [io.EOF] at the end of a stream
type FlateReader = pmd.FlateReader
