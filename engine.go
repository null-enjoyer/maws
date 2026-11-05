//go:build linux

package maws

// Handler receives a complete WebSocket message. Calls for one connection are
// ordered on its shard. Different shards may invoke a Handler concurrently.
// Callbacks must not block. A non-nil error tears the connection down.
type Handler interface {
	// Handle is invoked per message. data is Engine-owned and valid only for the
	// call. WriteMessage does not retain it; other retention requires a copy
	Handle(c *Conn, typ MessageType, data []byte) error
}

// OpenHandler is an optional interface a Handler may implement to observe connection open
type OpenHandler interface {
	// HandleOpen is called once, before any Handle call
	HandleOpen(c *Conn)
}

// PingHandler replaces the automatic pong reply. Use Conn.Pong to reply.
// It follows Handler's callback rules. A Conn.SetPingHandler takes precedence.
type PingHandler interface {
	HandlePing(c *Conn, data []byte) error
}

// PongHandler observes incoming pongs and follows Handler's callback rules
type PongHandler interface {
	HandlePong(c *Conn, data []byte) error
}

// CloseHandler is an optional interface a Handler may implement to observe connection teardown
type CloseHandler interface {
	// HandleClose is called exactly once per connection with the teardown cause.
	// Peer Close frames carry a status readable with CloseStatus. Other causes
	// include protocol, handler, transport and shutdown errors. io.EOF can report
	// transport EOF or local teardown, including CloseNow.
	HandleClose(c *Conn, err error)
}

// EngineOptions configures NewEngine. The Engine is Linux-only and serves
// plaintext ws:// connections. It cannot drive a *tls.Conn, so terminate TLS at
// a proxy
type EngineOptions struct {
	// Upgrader supplies the HTTP handshake settings and per-connection limits
	Upgrader

	// Workers is the number of shards (epoll instances + loops). <= 0 defaults to runtime.NumCPU()
	Workers int

	// WriteQueueLimit caps per-connection outbound backlog in bytes. Over it the conn is
	// torn down as a slow consumer. <= 0 uses a default floor (raised to max message size)
	WriteQueueLimit int

	// SpinBudget is zero-timeout poll cycles to spin after activity before parking the
	// loop. Zero selects the default, negative disables spinning
	SpinBudget int
}
