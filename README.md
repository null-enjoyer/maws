# maws

[![CI](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml/badge.svg)](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/null-enjoyer/maws.svg)](https://pkg.go.dev/github.com/null-enjoyer/maws)
[![Go Report Card](https://goreportcard.com/badge/github.com/null-enjoyer/maws)](https://goreportcard.com/report/github.com/null-enjoyer/maws)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

**A fast, low-allocation WebSocket library for Go (RFC 6455 / RFC 7692).** Two server runtimes and a
client, over one protocol core:

- a **blocking `Conn`** server - goroutine-per-connection, the easy default;
- an opt-in **epoll `Engine`** server - event-driven, no goroutine per connection, built for
  event-loop throughput and high idle-connection density;
- a **`Dialer`** client (`Dial` / `DialConn`) over the same codec - runs the RFC 6455 client
  handshake and masks outbound frames.

```go
import "github.com/null-enjoyer/maws"
```

The core library has **no third-party dependencies** - standard library plus `internal/` only; the
optional faster compression engine is a separate opt-in module. API docs live at
[pkg.go.dev/github.com/null-enjoyer/maws](https://pkg.go.dev/github.com/null-enjoyer/maws).

> **Versioning:** maws follows [semver](https://semver.org). During the v0.x series breaking changes
> land only in minor releases and are called out in the [CHANGELOG](./CHANGELOG.md).

**Contents:** [Why maws?](#why-maws) · [Benchmarks](#benchmarks) · [Install](#install) ·
[Quick start](#quick-start) · [`Conn` vs `Engine`](#which-runtime-conn-vs-engine) ·
[Migration](#drop-in-migration-compat) · [Autobahn](#autobahn-conformance) ·
[Compression](#permessage-deflate-rfc-7692) · [API](#api) · [Design](#design) ·
[Contributing](#contributing) · [License](#license)

## Why maws?

maws is **performance-first**, and its standout is the opt-in **epoll `Engine`** - an event loop that
holds many thousands of mostly-idle connections without a goroutine apiece, for connection density
the goroutine-per-connection model can't match. You don't pay for it up front: the blocking `Conn`
is the easy default, and you reach for the `Engine` when connection scale is the bottleneck
([which should I use?](#which-runtime-conn-vs-engine)).

- An opt-in epoll event loop: the `Engine` drives I/O from a small worker pool over epoll (Linux;
  a transparent goroutine-per-connection fallback elsewhere), so idle connections cost memory rather
  than goroutines.
- Low, pinned allocations: `WriteMessage` is **0 allocs/op** and streaming `NextReader` is **1
  alloc/op** - not an aspiration but a guarantee enforced on every CI run by `alloc_test.go`.
- Two runtimes, one verified protocol: the blocking `Conn` and the epoll `Engine` share one set
  of leaf codecs; a differential test pins their behavior identical, and all three server code
  paths (`Conn`, the internal push parser, `Engine`) pass the same conformance catalog.
- Dependency-free core: stdlib + `internal/` only; the epoll loop uses `syscall`, not
  `golang.org/x/sys`.
- A drop-in path if you need one: the optional [`compat/*`](#drop-in-migration-compat) packages
  present the gorilla, coder, and gws APIs on top of maws, so the core keeps its lean surface while a
  migration stays close to a single import swap.

## Benchmarks

[Benchmark harness and methodology](https://github.com/null-enjoyer/maws-bench).

## Install

```
go get github.com/null-enjoyer/maws
```

Go 1.25+. The epoll `Engine` is Linux-only; on other platforms it transparently falls back to a
goroutine-per-connection runtime with the identical handler contract.

## Quick start

### Blocking server (the default)

```go
var up = maws.Upgrader{} // same-origin by default; set OriginPatterns / Compression as needed

func handler(w http.ResponseWriter, r *http.Request) {
	c, err := up.Upgrade(w, r)
	if err != nil {
		return // Upgrade already wrote the HTTP error
	}
	defer c.CloseNow()
	for {
		typ, msg, err := c.ReadMessage()
		if err != nil {
			return // peer closed (maws.CloseStatus(err)) or a transport error
		}
		if err := c.WriteMessage(typ, msg); err != nil {
			return
		}
	}
}
```

For multi-megabyte messages use the streaming `NextReader` / `NextWriter`, which never buffer the
whole message:

```go
typ, r, _ := c.NextReader()
w, _ := c.NextWriter(typ)
io.Copy(w, r); w.Close()
```

### Event-driven Engine (epoll, opt-in)

```go
type echo struct{}

// Handle runs on a shared event-loop goroutine: it must not block, and data
// is valid only until it returns (copy to retain). WriteMessage copies, so
// echoing is safe as-is.
func (echo) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

func main() {
	eng, _ := maws.NewEngine(echo{}, maws.EngineOptions{})
	defer eng.Close()                 // closes every connection and stops the loop
	http.Handle("/ws", eng.Handler()) // upgrades, then the loop drives I/O
	http.ListenAndServe(":8080", nil)
}
```

### Client (Dialer)

```go
c, resp, err := maws.Dial(context.Background(), "wss://echo.example.com/ws")
if err != nil {
	// errors.Is(err, maws.ErrBadHandshake) on a non-101; resp is returned for inspection.
	log.Fatal(err)
}
defer c.CloseNow()

if err := c.WriteMessage(maws.Text, []byte("hello")); err != nil {
	log.Fatal(err)
}
typ, msg, err := c.ReadMessage()
```

`Dial` returns a client `*Conn` with the **same method set** as the server side - it just masks
outbound frames per RFC 6455. For TLS config, subprotocols, compression, a custom dialer, request
headers, or a handshake timeout, use a `Dialer`:

```go
d := &maws.Dialer{Subprotocols: []string{"chat"}, Compression: true, HandshakeTimeout: 10 * time.Second}
c, _, err := d.Dial(ctx, "wss://host/ws")
```

`Dialer.DialConn(ctx, nc, url)` runs the handshake over a `net.Conn` you already established (e.g. a
proxied or pre-TLS-wrapped connection).

See [`examples/`](examples/) for runnable echo, engine, client, chat, compression, and compat
programs.

## Which runtime? `Conn` vs `Engine`

Both serve the same protocol over the same codec; they differ only in the concurrency model. Start
with the blocking `Conn`; move to the `Engine` when idle-connection density is your bottleneck.

| | blocking `Conn` (default) | epoll `Engine` (opt-in) |
|---|---|---|
| **model** | goroutine per connection; you call `ReadMessage` / `WriteMessage` | event loop; you implement `Handle(conn, type, data)` |
| **best for** | per-message work (DB, business logic), request/response, moderate connection counts | very many *mostly-idle* connections - presence, pub/sub, fan-out |
| **handler may block?** | yes - it runs on your own goroutine | **no** - it runs on a shared event-loop goroutine; offload slow work and write back from another goroutine |
| **reads & deadlines** | full: streaming `NextReader`, per-connection `SetReadDeadline` | the handler `Conn` is **write-only** (the loop drives reads); no per-connection deadline |
| **platform** | all | epoll on Linux; transparent goroutine-per-connection fallback elsewhere |
| **rule of thumb** | **start here** | switch when you hold tens of thousands of connections that are idle most of the time |

In short: the `Conn` trades a goroutine per connection for a simple, fully-featured blocking API; the
`Engine` trades that ergonomics for connection density. Most services should start with `Conn`.

## Drop-in migration (`compat`)

Already using gorilla, coder, or gws? The `compat/*` packages present each library's public API -
backed entirely by maws, **importing no third-party WebSocket dependency**. For the common surface
they are **near drop-in / source-compatible**: many apps migrate by changing a single import, but
some APIs differ or need small edits (see the divergences). Both server and client sides are covered.

| from | change the import to | divergences |
|------|----------------------|-------------|
| `github.com/gorilla/websocket` | `github.com/null-enjoyer/maws/compat/gorilla` | [`gorilla/doc.go`](compat/gorilla/doc.go) |
| `github.com/coder/websocket` | `github.com/null-enjoyer/maws/compat/coder` | [`coder/doc.go`](compat/coder/doc.go) |
| `github.com/lxzan/gws` | `github.com/null-enjoyer/maws/compat/gws` | [`gws/doc.go`](compat/gws/doc.go) |

```go
// before
import gorilla "github.com/gorilla/websocket"
// after - same Upgrader / Dialer / Conn calls, maws underneath
import gorilla "github.com/null-enjoyer/maws/compat/gorilla"
```

The shims cover the common server + client surface (upgrade/dial, read/write, JSON helpers, close
codes, compression on/off). Some behaviors can't be matched on maws's core and are documented as
no-ops, defaults, or unsupported in each package's `doc.go`. The key divergences:

- Inbound ping/pong/close callbacks never fire: control frames are auto-handled by the core, so
  handlers registered for them are no-ops (all shims).
- permessage-deflate is no-context-takeover only.
- **gws** does *not* validate `Origin` - it sets `OriginPatterns: ["*"]`, so any origin is accepted
  (matching gws's permissive default and overriding maws's same-origin default); the gorilla and coder
  shims keep a same-origin policy.
- **gorilla**'s `Upgrade` `responseHeader` argument is accepted but dropped.

See each package's `doc.go` for the full per-library list.

## Autobahn conformance

maws ships a **faithful Go-native reproduction** of the
[Autobahn Testsuite](https://github.com/crossbario/autobahn-testsuite) catalog (§1-13, server role,
517 cases), checked byte-for-byte against the upstream cases (catalog in
[`internal/conformance/autobahn/CASES.md`](internal/conformance/autobahn/CASES.md)). It runs
in-process with no external dependencies and exercises **all three server code paths** (blocking
`Conn`, push parser, epoll `Engine`) plus the client gate:

```
go test ./internal/conformance/autobahn/
```

The server result is **466 OK + 36 conformant declines + 15 informational, 0 fail**, identical
across all three code paths. The 36 declines are the reduced-`server_max_window_bits`
permessage-deflate cases that the default stdlib `compress/flate` engine cannot emit - declining is
RFC 7692 §7.1.2-conformant.

The **client** runtime is held to the same bar by the inverted gate (`TestAutobahnClient`): the
§1-10 + §12 catalog (391 cases) driven by a raw fuzzingserver peer against the `Dialer`, **0 fail**
(§13 offer-negotiation is N/A to a fixed-offer client).

For cross-checking, the official `crossbario/autobahn-testsuite` Docker harness is also wired
(`internal/conformance/autobahn/config/`, server = `examples/echo`) and regenerates the same verdict
where Docker is available.

## permessage-deflate (RFC 7692)

Off by default; enable with `Upgrader.Compression = true` (or `EngineOptions.Upgrader.Compression`).
maws negotiates **no context takeover** in both directions (bounded memory at scale), compresses
non-empty text/binary messages, and enforces a zip-bomb cap on the *decompressed* size
(`MaxMessageSize`).

### Pluggable compression engine

`package maws` exposes the deflate seam as exported type aliases - `FlateFactory`, `FlateWriter`,
`FlateReader` - and both `Upgrader` and `Dialer` carry a `FlateFactory` field. A **nil
`FlateFactory` selects the default: stdlib `compress/flate`**, which keeps the core dependency-free.
The `Engine` inherits the factory from its embedded `Upgrader`. Any type satisfying `FlateFactory`
works - drop in a pooled or cgo-backed deflate codec of your own; the negotiated extension and wire
format stay standard `permessage-deflate` (RFC 1951 deflate) either way.

To opt into the faster [`klauspost/compress`](https://github.com/klauspost/compress) flate engine,
add the separate `compress/klauspost` module and supply its factory:

```
go get github.com/null-enjoyer/maws/compress/klauspost
```

```go
import "github.com/null-enjoyer/maws/compress/klauspost"

up := maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
// same field on the client:
d := &maws.Dialer{Compression: true, FlateFactory: klauspost.Factory{}}
```

The wire output is identical RFC 1951 deflate either way - only the encoder implementation (and its
speed/allocation profile) changes.

## API

Full reference:
[pkg.go.dev/github.com/null-enjoyer/maws](https://pkg.go.dev/github.com/null-enjoyer/maws). The
surface is four types plus one helper:

| | role |
|---|---|
| `Upgrader` | server handshake - `Upgrade(w, r)` promotes an HTTP request to a `*Conn` |
| `Dialer` | client handshake - `Dial(ctx, url)` / `DialConn(ctx, nc, url)` return a `*Conn`; package-level `Dial` uses `DefaultDialer` |
| `Conn` | one connection, server or client: read/write messages, streaming `NextReader` / `NextWriter`, ping, close, deadlines, read limit |
| `Engine` | opt-in event loop that owns many connections and calls your `Handler` as messages arrive |
| `CloseStatus(err)` | the peer close code carried by a read error, or `StatusNoClose` (-1) for a self-detected failure or transport error |

What godoc can't say method-by-method - the cross-cutting contracts:

**Concurrency:** the write path is serialized on an internal mutex - `WriteMessage`, `Ping`, and
`Close` are safe to call from multiple goroutines, and control frames may be sent while a streaming
`NextWriter` message is in progress. The read path is single-goroutine: don't call `ReadMessage` /
`NextReader` from more than one goroutine at a time.

**Defaults:** the zero-value `Upgrader` accepts same-origin requests and requests with no `Origin`
header (non-browser clients); cross-origin browser requests are rejected unless they match
`OriginPatterns`. Inbound messages are capped at **32 MiB** (`MaxMessageSize`; with compression the
cap applies to the *decompressed* size), the write buffer defaults to 4 KiB, and the server read
buffer reuses the hijacked connection's buffer. Compression is off by default.

**Engine connection contract:** the `*Conn` delivered to a `Handler` is **write-only** (the Engine
drives reads and calls you) - its read methods and per-connection deadlines are not available; the
inbound size limit is fixed at upgrade by `EngineOptions.Upgrader.MaxMessageSize`. Handler callbacks
run on a shared event-loop goroutine and **must not block**; offload slow work and write back from
another goroutine (cross-goroutine writes are safe). A `Handler` may also implement the optional
`OpenHandler` (`HandleOpen(c)`, once before the first `Handle`) and `CloseHandler` (`HandleClose(c,
err)`, once at teardown with the cause) interfaces for connection-lifecycle notifications.

## Design

- One protocol, two drivers: leaf codecs (`internal/frame` header + masking, `internal/utf8x`
  incremental UTF-8, `internal/pmd` deflate, `internal/httphead` handshake) are shared; the blocking
  `Conn` drives them pull-mode (`read.go` / `write.go`), the Engine drives the push-mode parser
  (`internal/proto`) over an epoll loop (`internal/epoll`, stdlib-only). A differential test pins the
  two paths to identical behavior.
- Single-buffer, single-syscall framing; in-place masking; a power-of-two size-class buffer pool
  (`internal/pool`), plus a bounded shared big-buffer free-list (`internal/pool/bigpool.go`)
  that recycles multi-hundred-MiB reassembly buffers across messages (surviving the inter-message GC,
  unlike `sync.Pool`) under a fixed retained budget independent of connection count.
- No `golang.org/x/sys`: epoll uses the stdlib `syscall` package, so the core module stays
  dependency-free.

## Contributing

Contributions are welcome - see [CONTRIBUTING.md](./CONTRIBUTING.md) for how to build, test, and
submit changes. Please report security vulnerabilities privately per [SECURITY.md](./SECURITY.md)
rather than opening a public issue.

## License

[MIT](./LICENSE). Written from the RFC 6455 / RFC 7692 specifications.
