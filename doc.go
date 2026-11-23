// Package maws provides WebSocket clients and servers for RFC 6455 and RFC 7692
//
// Use [Upgrader.Upgrade] to accept a connection and [Dial] or [Dialer] to connect
// to a server. [NewEngine] provides an event-driven server on Linux.
//
// # Connections
//
// Blocking connections support one reader at a time and serialize writes.
// Keep reading to process ping, pong and close frames. Coordinate the lifetime
// of writers returned by [Conn.NextWriter] with other message writes.
// An observed read error is terminal.
//
// [Conn.ReadMessage] returns caller-owned data. [Conn.ReadMessageInto] reuses
// a caller's buffer. Readers from [Conn.NextReader] expire on the next message read.
// [Conn.Ping] sends without waiting. [Conn.PingContext] waits for a matching pong.
// [Conn.Close] sends a close frame. Use [Conn.CloseNow] to close the transport.
// [NewPreparedMessage] frames and compresses a message once for
// [Conn.WritePreparedMessage] on many server connections.
//
// # Engine
//
// [Engine] serves plaintext ws:// connections on Linux. Its connections are
// write-only and do not support per-connection deadlines. [Handler] callbacks
// must not block, may run concurrently across connections, and receive borrowed
// data valid only during the call. Call [Engine.Close] outside callbacks.
//
// # Compression
//
// Compression is disabled by default. When enabled on [Upgrader] or [Dialer],
// it uses permessage-deflate without context takeover. [FlateFactory] selects
// the compressor for outgoing messages, and a nil factory uses
// [compress/flate]. Incoming messages always use the built-in strict inflater.
//
// Compressed reads and writes buffer whole messages, including the streaming
// APIs. Decoded-size and compressed-input limits apply independently.
package maws
