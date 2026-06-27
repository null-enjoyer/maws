package maws

// Handler receives a complete WebSocket message for a connection. It is the
// only required handler; implementations may additionally satisfy OpenHandler
// and/or CloseHandler. Returning a non-nil error tears the connection down.
type Handler interface {
	// Handle is invoked once per fully reassembled application message. The
	// data slice is owned by the engine and is only valid for the duration
	// of the call; copy it if it must outlive the callback.
	Handle(c *Conn, typ MessageType, data []byte) error
}

// OpenHandler is an optional interface a Handler may implement to be notified
// when a connection has been accepted and registered with the engine.
type OpenHandler interface {
	// HandleOpen is called once, before any Handle call, after the
	// connection has been admitted to its shard.
	HandleOpen(c *Conn)
}

// CloseHandler is an optional interface a Handler may implement to be notified
// when a connection is torn down.
type CloseHandler interface {
	// HandleClose is called exactly once per connection as it is removed.
	// err carries the cause of the teardown (an io.EOF for a clean peer
	// close, a *closeError/*protocolError for protocol-level closes, or a
	// transport/shutdown error otherwise).
	HandleClose(c *Conn, err error)
}

// EngineOptions configures a NewEngine. The embedded Upgrader supplies the
// HTTP handshake settings (subprotocols, compression, buffer and message
// size limits) shared by every connection the engine accepts.
type EngineOptions struct {
	// Upgrader performs the HTTP-to-WebSocket handshake and provides the
	// per-connection limits used by the engine.
	Upgrader

	// Workers is the number of shards (epoll instances + event-loop
	// goroutines). When <= 0 it defaults to runtime.NumCPU().
	Workers int

	// WriteQueueLimit caps the per-connection outbound backlog in bytes; a
	// connection whose queue exceeds it is torn down as a slow consumer.
	// When <= 0 a default floor (raised to the max message size) is used.
	WriteQueueLimit int

	// SpinBudget is the number of zero-timeout poll cycles to keep spinning
	// after activity before parking the event loop. Zero selects the
	// default; a negative value disables spinning entirely.
	SpinBudget int
}
