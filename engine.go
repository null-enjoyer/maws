//go:build linux

package maws

// Handler receives complete WebSocket messages from an [Engine]. Calls for one
// connection are ordered. Different connections may invoke a Handler concurrently.
// Callbacks must not block. A non-nil error tears the connection down.
type Handler interface {
	// Handle is invoked per message. data is Engine-owned and valid only for the
	// call. [Conn.WriteMessage] does not retain it. Copy data before retaining it.
	Handle(c *Conn, typ MessageType, data []byte) error
}

// OpenHandler is an optional interface a [Handler] may implement to observe connection open
type OpenHandler interface {
	// HandleOpen is called once, before any Handle call
	HandleOpen(c *Conn)
}

// PingHandler replaces the automatic pong reply. Use [Conn.Pong] to reply.
// It follows [Handler]'s callback rules. [Conn.SetPingHandler] takes precedence.
type PingHandler interface {
	HandlePing(c *Conn, data []byte) error
}

// PongHandler observes incoming pongs and follows [Handler]'s callback rules
type PongHandler interface {
	HandlePong(c *Conn, data []byte) error
}

// CloseHandler is an optional interface a [Handler] may implement to observe connection teardown
type CloseHandler interface {
	// HandleClose is called exactly once per connection with the teardown cause.
	// Peer Close frames carry a status readable with [CloseStatus]. Other causes
	// include protocol, handler, transport and shutdown errors. io.EOF can report
	// transport EOF or local teardown, including CloseNow.
	HandleClose(c *Conn, err error)
}

// EngineOptions configures [NewEngine]
type EngineOptions struct {
	// Upgrader supplies the HTTP handshake settings and per-connection limits
	Upgrader

	// Workers sets the number of event-loop workers. Values <= 0 use [runtime.NumCPU],
	// which follows the process CPU affinity. Each worker holds a 2 MiB read buffer.
	// Tune the count against throughput, tail latency and CPU usage for the workload.
	Workers int

	// WriteQueueLimit caps pending outbound bytes and each encoded frame, including
	// its header. Exceeding the cap closes the connection, even with an empty queue.
	// Values <= 0 use the larger of 4 MiB and the message limit plus 14 frame-header
	// bytes, capped at the largest int.
	WriteQueueLimit int

	// SpinBudget is zero-timeout poll cycles to spin after activity before parking the
	// loop. Zero or negative disables spinning, the default. Spinning trades CPU for
	// wake latency.
	SpinBudget int
}
