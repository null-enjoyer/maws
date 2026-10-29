# Changelog

## [Unreleased]

The first release, v0.1.0, is in preparation. No versions have been published.

### Added

- Dependency-free WebSocket server and client APIs for RFC 6455, with HTTP upgrade,
  origin checks, subprotocol negotiation and TLS client connections.
- Blocking `Conn` with message and reader/writer APIs, reusable caller-owned read buffers,
  read/write deadlines and explicit close-frame and transport-close operations.
- Linux epoll `Engine` with ordered per-connection callbacks, shared shard loops and bounded
  outbound queues for slow consumers. The Engine serves plaintext connections; TLS termination
  belongs at a proxy.
- Optional permessage-deflate with no context takeover, decoded-message and compressed-input
  limits, and stdlib compression by default. The separate `compress/klauspost` module supplies
  an alternative codec.
- Partial migration adapters for Gorilla, coder and gws, with documented behavioral differences.
- Runnable echo, client, chat, compression and compatibility examples with shutdown handling.
- Go-native server and client conformance catalogs, pull/push differential checks and allocation
  regression tests.
- A separate benchmark module with workload accounting, diagnostics and reproducible reports.

### Compatibility

- All modules require Go 1.27.3 or newer.
- The blocking API is portable. `Engine` and its handler types are available only on Linux.
- Engine callbacks must not block. Per-connection read methods and deadline setters are unavailable
  on Engine connections.
- Compressed reader/writer APIs stage whole messages and use memory proportional to message size.
- Migration adapters are partial implementations. Review their package documentation before
  replacing an upstream import.
