package ws

import "github.com/null-enjoyer/maws/internal/pmd"

// Pluggable permessage-deflate engine (RFC 7692). maws drives compression
// through a small three-interface seam so the deflate engine is swappable WITHOUT
// importing any maws internal package. The default — a nil FlateFactory on an
// Upgrader, Dialer, or EngineOptions — is stdlib compress/flate, which keeps the
// root module dependency-free.
//
// To plug in a faster engine, supply a FlateFactory. The optional
// github.com/null-enjoyer/maws/compress/klauspost submodule provides one backed
// by github.com/klauspost/compress (faster and tighter at the same flate levels,
// wire-compatible); it lives in a separate module so the core stays dep-free:
//
//	import "github.com/null-enjoyer/maws/compress/klauspost"
//
//	up := ws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
//
// The factory only chooses the engine that produces raw DEFLATE bytes; it has no
// say in negotiation or the §4/§5 safety logic (window-bits decline, size cap,
// validation), so Compression's semantics are identical for any engine. A factory
// must be comparable (typically a zero-size struct) so all connections using the
// same value share one process-wide codec pool set.

// FlateFactory supplies the deflate engine for a connection's permessage-deflate
// codec. The zero value of the configuring type (a nil FlateFactory) selects the
// in-tree stdlib compress/flate engine, which is dependency-free; a non-nil
// factory selects a user-supplied engine (e.g. the klauspost submodule). It is an
// alias of the internal seam type so external code plugs in an engine without
// importing internal/pmd.
type FlateFactory = pmd.FlateFactory

// FlateWriter is the deflate-compressor shape a FlateFactory produces: it is
// bound to a destination io.Writer with Reset, fed message bytes with Write, and
// terminated per message with a sync-flushing Flush (RFC 7692 §7.2.1). A stdlib
// *flate.Writer satisfies it. It is an alias of the internal seam type.
type FlateWriter = pmd.FlateWriter

// FlateReader is the deflate-decompressor shape a FlateFactory produces: an
// io.Reader whose Reset rebinds it to a new source with an optional preset
// dictionary (the stdlib flate.Resetter signature). A stdlib flate reader
// satisfies it. It is an alias of the internal seam type.
type FlateReader = pmd.FlateReader
