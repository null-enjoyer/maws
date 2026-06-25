# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-06-24

### Added

- **Blocking `Conn` server** — goroutine-per-connection WebSocket server (`maws.Upgrade`,
  `maws.Conn`) with full RFC 6455 framing, UTF-8 validation, and control-frame handling.
- **Opt-in epoll `Engine`** — event-loop runtime (Linux; goroutine-per-conn fallback on
  Darwin/Windows) with a shared push-mode parser (`internal/proto`), zero per-conn goroutine
  overhead, and write coalescing.
- **Client `Dialer`** — `Dial` and `DialConn` for outbound WebSocket connections with TLS,
  proxy, and cookie-jar support.
- **permessage-deflate** — no-context-takeover compression (RFC 7692). Dependency-free
  stdlib default (`compress/flate`); optional klauspost engine available as a separate
  submodule.
- **mawscompat drop-in shims** — `mawscompat/gorilla`, `mawscompat/coder`, and `mawscompat/gws`
  packages provide interface-compatible replacements for popular WebSocket libraries, enabling
  migration without rewriting handler code.
- **Go-native Autobahn conformance harness** — `conformance/autobahn` runs the full 517-case
  Autobahn TestSuite against the blocking server, push-parser server, and epoll Engine server
  runtimes, plus a 391-case client gate against the maws `Dialer`, all within `go test`
  with no external toolchain required.

[Unreleased]: https://github.com/null-enjoyer/maws/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/null-enjoyer/maws/releases/tag/v0.1.0
