//go:build linux

package maws

// Handler receives a complete WebSocket message. A non-nil error tears the connection down
type Handler interface {
	// Handle is invoked per message. data is engine-owned, valid only for the call - copy to outlive it
	Handle(c *Conn, typ MessageType, data []byte) error
}

// OpenHandler is an optional interface a Handler may implement to observe connection open
type OpenHandler interface {
	// HandleOpen is called once, before any Handle call
	HandleOpen(c *Conn)
}

// CloseHandler is an optional interface a Handler may implement to observe connection teardown
type CloseHandler interface {
	// HandleClose is called exactly once per connection. err is the teardown cause:
	// io.EOF (clean peer close), *closeError/*protocolError (protocol close), else transport
	HandleClose(c *Conn, err error)
}

// EngineOptions configures NewEngine. The engine serves plaintext (ws://) only:
// it epolls the raw fd and cannot drive a *tls.Conn, so terminate TLS at a proxy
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
