# Changelog

## [0.1.1] - 2026-12-12

- Reduce the module download size by hosting the benchmark chart in maws-bench.
- Share HTTP shutdown handling across the server examples and test them on loopback.
- Expand coverage of client handshakes, streaming, compression, Engine backpressure
  and the Autobahn test harness.

The public API and WebSocket runtime are unchanged.

## [0.1.0] - 2026-12-12

### Added

- Dependency-free WebSocket server and client APIs for RFC 6455, with HTTP upgrade,
  origin checks, subprotocol negotiation and TLS client connections.
- Blocking `Conn` with message and reader/writer APIs, reusable caller-owned read buffers,
  read/write deadlines and explicit close-frame and transport-close operations.
- Ping/pong handlers, automatic pong replies and contextual ping waits.
- Linux epoll `Engine` with ordered per-connection callbacks, shared shard loops and bounded
  outbound queues for slow consumers. The Engine serves plaintext connections; TLS termination
  belongs at a proxy. Shard loops block between events unless `SpinBudget` opts into busy polling.
- Direct TCP serving through `Engine.Serve`, with bounded HTTP
  handshakes and listener shutdown.
- Immutable `PreparedMessage` values for server fan-out, with shared frames and bounded
  per-configuration compression caching.
- Optional permessage-deflate with no context takeover, decoded-message and compressed-input
  limits, and stdlib compression by default. A copyable klauspost adapter implements the
  outgoing-only `FlateFactory` interface. Incoming messages use the built-in strict inflater.
- Runnable echo, client, chat and compression examples with shutdown handling.
- Go-native server and client conformance catalogs, pull/push differential checks and allocation
  regression tests.

### Compatibility

- The library requires Go 1.27.5 or newer.
- The blocking API is portable. `Engine` and its handler types are available only on Linux.
- Engine callbacks must not block. Per-connection read methods and deadline setters are unavailable
  on Engine connections.
- Compressed reader/writer APIs stage whole messages and use memory proportional to message size.
