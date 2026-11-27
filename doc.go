// Package maws provides WebSocket clients and servers for RFC 6455 and RFC 7692
//
// Use [Upgrader.Upgrade] to accept a connection and [Dial] or [Dialer] to connect
// to a server. [NewEngine] provides an event-driven server on Linux.
//
// # Connections
//
// Blocking [Conn] connections allow one reader and serialize writes. Keep reading
// to process control frames. See [Conn] for buffer ownership, writer lifetimes
// and error semantics. [PreparedMessage] supports frame reuse and lazy
// compression for server fan-out.
//
// # Engine
//
// [Engine] serves plaintext ws:// on Linux. Its connections use [Handler] callbacks
// instead of reads and reject deadlines. Callbacks must not block and may run
// concurrently across connections. Their data is borrowed for the call.
// Call [Engine.Close] outside callbacks.
//
// # Compression
//
// Enable permessage-deflate through [Upgrader] or [Dialer]. It uses no context
// takeover. [FlateFactory] selects the outgoing compressor. Nil uses
// [compress/flate]. Incoming messages use the built-in strict inflater.
// Compressed APIs buffer whole messages. Decoded-size and compressed-input
// limits apply independently.
package maws
