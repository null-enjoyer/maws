// Package maws provides a dependency-free WebSocket client and server for Go,
// with an optional epoll event loop on Linux.
//
// Use [Upgrader.Upgrade] to accept a connection and [Dial] or [Dialer] to connect
// to a server. Both support RFC 6455 and permessage-deflate (RFC 7692).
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
// [NewEngine] starts an [Engine] for plaintext ws:// on Linux.
// Connections use [Handler] callbacks instead of reads and reject deadlines.
// Callbacks must not block and may run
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
