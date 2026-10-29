// Package maws (Just Websocket Server) implements RFC 6455 WebSockets and
// RFC 7692 permessage-deflate with blocking and Linux epoll server runtimes
//
// The package exposes three entry points layered over a single shared protocol
// core:
//
//   - Upgrader promotes an incoming net/http request to a WebSocket Conn on the
//     server side
//   - Dialer (and the package-level Dial helper) establishes a client Conn to a
//     ws:// or wss:// endpoint
//   - Engine is an opt-in, event-driven server that multiplexes many
//     connections over epoll (Linux only)
//
// # Connection model
//
// A Conn is a blocking, goroutine-per-connection handle: the caller drives reads
// and writes from its own goroutine using net-style deadlines. This is the right
// default for most workloads
//
// Use one reader goroutine per connection. ReadMessage returns caller-owned
// data, while ReadMessageInto can reuse the caller's buffer. NextReader handles
// expire on the next message-reading call. Writes are serialized, but starting
// a new message finalizes any open NextWriter. Applications must coordinate
// writers that span multiple calls. An observed read error is terminal.
//
// For servers holding a very large number of mostly idle connections, the Engine
// pins each connection to one epoll shard. Its callbacks run on that shard's
// event-loop goroutine and must not block. Different shards may call the same
// Handler concurrently. Callback data is borrowed for the duration of the call,
// and the Conn is write-only. Writes attempt a nonblocking send and queue any
// unsent bytes within a per-connection limit. Per-connection deadlines are not
// supported. The Engine serves plaintext ws:// connections and is absent on
// other platforms.
//
// Close sends a close frame, or admits it to an Engine queue, without waiting
// for a peer reply. CloseNow closes a blocking transport immediately or schedules
// Engine teardown. Engine.Close waits for its shard loops and callbacks, so call
// it outside those callbacks.
//
// # Compression
//
// permessage-deflate (RFC 7692) is negotiated during the handshake when enabled
// via the Compression option on Upgrader or Dialer. It is off by default and
// uses no context takeover in either direction. The DEFLATE codec is pluggable
// through a FlateFactory: a nil factory selects the standard library
// compress/flate (keeping the core dependency-free), while the separate
// github.com/null-enjoyer/maws/compress/klauspost module supplies an alternative
// engine. Implementations may emit different interoperable RFC 1951 streams. Any
// implementation satisfying FlateFactory may be supplied
//
// Compressed reads inflate a complete message before delivering its contents.
// Compressed NextWriter calls collect plaintext until finalization. These paths
// use memory proportional to message size. Decoded-size and compressed-input
// limits bound inbound resources independently.
//
// # Allocations
//
// Allocation tests cover uncompressed writes, reusable read buffers and streaming
// readers. ReadMessage allocates caller-owned storage for each nonempty message
package maws
