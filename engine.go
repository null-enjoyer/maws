package ws

// This file holds the platform-independent public surface of the event-driven
// runtime. The Engine itself has two implementations selected by build tag:
// engine_linux.go drives connections through an epoll event loop with no
// goroutine per connection, and engine_other.go provides a goroutine-per-conn
// fallback so the same API compiles and runs on every platform. The types below
// are shared by both so callers write identical code regardless of platform.

// Handler is the application's inbound-message callback for the Engine. Handle
// is invoked once per COMPLETE data message; typ is Text or Binary and data is
// the decoded (and, if negotiated, decompressed) message payload.
//
// On Linux data ALIASES a reusable per-shard buffer and is valid ONLY until
// Handle returns — copy it to retain it past the call. Writes back to the
// connection (c.WriteMessage / c.NextWriter / c.Ping) are allowed from inside
// Handle and from other goroutines. Returning a non-nil error tears the
// connection down.
type Handler interface {
	Handle(c *Conn, typ MessageType, data []byte) error
}

// OpenHandler is an OPTIONAL interface a Handler may also implement. When it
// does, HandleOpen is invoked once per connection, after the handshake and
// registration succeed and before the first Handle, so the application can
// initialise per-connection state. It is detected by a type assertion on the
// Handler (the http.Flusher-style optional-interface idiom).
type OpenHandler interface {
	HandleOpen(c *Conn)
}

// CloseHandler is an OPTIONAL interface a Handler may also implement. When it
// does, HandleClose is invoked exactly once per connection as it is torn down,
// with err describing the cause: a *closeError for a peer close (inspect it with
// CloseStatus), a protocol/transport failure, or the error a Handler returned.
// It is detected by a type assertion on the Handler.
type CloseHandler interface {
	HandleClose(c *Conn, err error)
}

// EngineOptions configures NewEngine. It embeds Upgrader so the handshake policy
// (Subprotocols, OriginPatterns, Compression, MaxMessageSize, buffer sizes) is
// configured exactly as for the blocking server.
type EngineOptions struct {
	// Upgrader is the embedded handshake policy applied to every upgrade the
	// Engine's Handler serves.
	Upgrader

	// Workers is the number of epoll shards (Linux) / has no effect on the
	// goroutine-per-conn fallback. 0 selects runtime.NumCPU(). Each shard owns
	// one epoll instance and one loop goroutine; a connection is pinned to the
	// shard fd%Workers for its lifetime.
	Workers int
}
