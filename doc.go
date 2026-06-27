// Package maws is a fast, low-allocation WebSocket library for Go implementing
// RFC 6455 (the WebSocket protocol) and RFC 7692 (permessage-deflate
// compression).
//
// The package exposes three entry points layered over a single shared protocol
// core, so server and client connections behave identically once established:
//
//   - Upgrader promotes an incoming net/http request to a WebSocket Conn on the
//     server side.
//   - Dialer (and the package-level Dial helper) establishes a client Conn to a
//     ws:// or wss:// endpoint.
//   - Engine is an opt-in, event-driven server that multiplexes many
//     connections over epoll.
//
// # Connection model
//
// A Conn is a blocking, goroutine-per-connection handle. Reads and writes are
// driven by the caller from its own goroutine using net-style deadlines, which
// keeps simple servers and clients easy to reason about. This is the right
// default for most workloads.
//
// For servers that must hold a very large number of mostly idle connections,
// the Engine offers an event-driven alternative. On Linux it uses epoll to
// service many connections from a small worker pool, invoking a user Handler as
// messages arrive rather than dedicating a goroutine to each connection. On
// non-Linux platforms the Engine transparently falls back to a
// goroutine-per-connection implementation with the same API, so application
// code is portable without build tags.
//
// As a rule of thumb, start with Conn and move to the Engine only when
// idle-connection density is the bottleneck: the Engine trades ergonomics for
// scale. Its Handler runs on a shared event-loop goroutine and must not block,
// and the Conn it receives is write-only (the loop drives reads).
//
// # Compression
//
// permessage-deflate (RFC 7692) is negotiated during the handshake when enabled
// via the Compression option on Upgrader or Dialer; it is off by default and
// uses no context takeover in either direction. The DEFLATE codec is pluggable
// through a FlateFactory: a nil factory selects the standard library
// compress/flate (keeping the core dependency-free), while the separate
// github.com/null-enjoyer/maws/compress/klauspost module supplies a faster engine
// that emits identical RFC 1951 bytes. Any implementation satisfying
// FlateFactory may be supplied.
//
// # Allocations
//
// The library is written to avoid per-message heap allocations on the hot read
// and write paths; this property is enforced by allocation tests in the package
// rather than left as an aspiration.
package maws
