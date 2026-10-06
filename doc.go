// Package maws is a fast, low-allocation WebSocket library for Go implementing
// RFC 6455 (the WebSocket protocol) and RFC 7692 (permessage-deflate
// compression)
//
// The package exposes three entry points layered over a single shared protocol
// core, so server and client connections behave identically once established:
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
// For servers holding a very large number of mostly idle connections, the Engine
// is an event-driven alternative. It uses epoll to service many connections from
// a small worker pool, invoking a user Handler as messages arrive. Its Handler
// runs on a shared event-loop goroutine and must not block, and the Conn it
// receives is write-only (the loop drives reads). Writes enter a bounded queue,
// and CloseNow schedules asynchronous teardown. Per-connection deadlines are not
// supported. The Engine is Linux-only and serves plaintext ws:// connections;
// the type is absent on other platforms, so referencing it there fails to compile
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
// # Allocations
//
// The hot read and write paths avoid per-message heap allocations, a property
// enforced by allocation tests in the package
package maws
