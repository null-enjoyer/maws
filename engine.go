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
// The Conn passed to Handle is WRITE-ONLY: the Engine drives reads through its
// own parser, so c.ReadMessage / c.NextReader return an error
// (errEngineRead) and must not be used; write back with c.WriteMessage /
// c.NextWriter / c.Ping. c.SetReadDeadline / c.SetWriteDeadline return an error
// (the Engine has no per-conn netpoller deadline), and c.SetReadLimit has no
// effect (the inbound limit is fixed at upgrade by EngineOptions.MaxMessageSize).
//
// data MUST NOT be retained past the call without copying — on ANY platform. On
// the epoll runtime it aliases a reusable per-shard buffer; on the
// goroutine-per-conn fallback it aliases a reusable per-conn scratch buffer. In
// both cases the next message overwrites it, so a retained slice is corrupted.
// Copy it (append to your own slice) to keep it.
//
// BLOCKING CONTRACT: under the epoll runtime Handle runs INLINE on a shared
// shard event-loop goroutine that drives every connection on its shard (one of
// EngineOptions.Workers). A Handle that blocks (a slow query, a channel send to a
// full channel, a lock) stalls EVERY other connection on that shard. Do slow work
// in a separate goroutine and write the result back asynchronously — writes from
// other goroutines are safe and serialized. (The goroutine-per-conn fallback does
// not share a loop, but write portable handlers as if it did.)
type Handler interface {
	Handle(c *Conn, typ MessageType, data []byte) error
}

// OpenHandler is an OPTIONAL interface a Handler may also implement. When it
// does, HandleOpen is invoked once per connection, after the handshake and
// registration succeed and before the first Handle, so the application can
// initialise per-connection state. It is detected by a type assertion on the
// Handler (the http.Flusher-style optional-interface idiom).
//
// BLOCKING CONTRACT: like Handle, under the epoll runtime HandleOpen runs inline
// on the shared shard loop goroutine and MUST NOT block — offload slow setup to a
// goroutine. The Conn is write-only here too (see Handler).
type OpenHandler interface {
	HandleOpen(c *Conn)
}

// CloseHandler is an OPTIONAL interface a Handler may also implement. When it
// does, HandleClose is invoked exactly once per connection as it is torn down,
// with err describing the cause: a *closeError for a peer close (inspect it with
// CloseStatus), a protocol/transport failure, or the error a Handler returned.
// It is detected by a type assertion on the Handler.
//
// BLOCKING CONTRACT: like Handle, under the epoll runtime HandleClose runs inline
// on the shared shard loop goroutine and MUST NOT block — offload slow teardown
// to a goroutine.
type CloseHandler interface {
	HandleClose(c *Conn, err error)
}

// EngineOptions configures NewEngine. It embeds Upgrader so the handshake policy
// (Subprotocols, OriginPatterns, Compression, FlateFactory, MaxMessageSize,
// buffer sizes) is configured exactly as for the blocking server.
type EngineOptions struct {
	// Upgrader is the embedded handshake policy applied to every upgrade the
	// Engine's Handler serves. Its FlateFactory selects the permessage-deflate
	// engine for every connection the Engine drives (nil = the dependency-free
	// stdlib default); set it via EngineOptions{Upgrader: ws.Upgrader{...}}, the
	// same way Compression and the other handshake fields are configured.
	Upgrader

	// Workers is the number of epoll shards (Linux) / has no effect on the
	// goroutine-per-conn fallback. 0 selects runtime.NumCPU(). Each shard owns
	// one epoll instance and one loop goroutine; a connection is pinned to the
	// shard fd%Workers for its lifetime.
	Workers int

	// WriteQueueLimit is the per-connection outbound high-water mark in bytes
	// (Linux epoll runtime only). It bounds the unsent BACKLOG: when a write
	// arrives while a connection's queued-but-unsent bytes already exceed it, the
	// Engine tears the connection down as a slow consumer rather than buffering
	// without bound (an OOM vector under a fast producer + slow/stalled peer). A
	// single message is always allowed to queue (it is already capped by
	// MaxMessageSize), so queue depth is bounded by WriteQueueLimit + one message
	// and a legitimate large message is never dropped. 0 selects a default of
	// max(MaxMessageSize, 4 MiB) so one in-flight message plus its trailing control
	// frames never trips the guard. It has no effect on the goroutine-per-conn
	// fallback, where a blocking socket write applies natural backpressure instead.
	WriteQueueLimit int

	// SpinBudget tunes the shard loop's busy-poll window (Linux epoll runtime only).
	// On waking from a park with work the loop polls epoll non-blocking for up to
	// this many iterations before parking again, keeping the loop goroutine's P hot
	// across a message's brief multi-segment arrival window — this cuts per-wakeup
	// scheduler latency and materially improves latency-bound small/mid-size echo
	// (e.g. 64 KiB) throughput and tail latency.
	//
	// Tradeoff (read before changing the default): a WHOLLY IDLE connection/server
	// parks immediately (no window opens), so the 1M-idle-conn efficiency is intact.
	// But under SUSTAINED traffic this spends CPU for latency — a busy shard spins
	// through inter-event gaps and can hold a meaningful fraction of a core. The cost
	// is BOUNDED (≤ budget polls per park; mid-window work does not re-extend it, so
	// it cannot be pinned at 100% or weaponized) but it is not free.
	//
	// 0 selects a low-latency default (defaultSpinBudget); a NEGATIVE value disables
	// the busy-poll (park immediately — lowest CPU, highest wakeup latency). Set it
	// negative for latency-insensitive or strictly CPU-frugal deployments.
	SpinBudget int
}
