# maws

[![CI](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml/badge.svg)](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/null-enjoyer/maws.svg)](https://pkg.go.dev/github.com/null-enjoyer/maws)
[![Go Report Card](https://goreportcard.com/badge/github.com/null-enjoyer/maws)](https://goreportcard.com/report/github.com/null-enjoyer/maws)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

**A high-performance WebSocket library for Go** — a fast, low-allocation RFC 6455 / RFC 7692
WebSocket library with two **server** runtimes and a **client**, over one protocol core:

- a **blocking `Conn`** server (goroutine-per-connection) — the easy default,
- an opt-in **epoll `Engine`** server (event-driven, no goroutine per connection) — designed for
  event-loop throughput and high idle-connection density, and
- a **`Dialer`** client (`Dial` / `DialConn`) over the same codec — runs the RFC 6455 client
  handshake and masks outbound frames.

The server is verified against a faithful Go-native reproduction of the Autobahn Testsuite (§1–13)
and the client against the inverted gate (§1–10 + §12); both include permessage-deflate. The core
library has **zero third-party dependencies** (stdlib + `internal/` only); the optional faster
compression engine is a separate opt-in module.

```go
import "github.com/null-enjoyer/maws"
```

API docs: [pkg.go.dev/github.com/null-enjoyer/maws](https://pkg.go.dev/github.com/null-enjoyer/maws).

> **Stability:** pre-1.0. The API may still change; the [API surface (v1)](#api-surface-v1)
> section describes the target shape we are stabilizing toward.

## Why another WebSocket library?

maws is the **performance-first** WebSocket library — it owns its API (no gorilla-compat
baggage) and ships an epoll event loop the goroutine-per-conn model can't match at scale. Need a
drop-in anyway? The optional [`mawscompat/*`](#drop-in-migration-mawscompat) packages present the
gorilla, coder, and gws APIs on top of maws, so the core keeps its lean API while a migration
stays close to a single import swap.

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

For multi-megabyte messages use the streaming `NextReader`/`NextWriter` (never buffers the whole
message):

```go
typ, r, _ := c.NextReader()
w, _ := c.NextWriter(typ)
io.Copy(w, r); w.Close()
```

### Event-driven Engine (epoll, opt-in)

```go
type echo struct{}

// Handle runs on a shared event-loop goroutine: it MUST NOT block, and `data`
// is valid only until it returns (copy to retain). WriteMessage copies, so echo
// is safe as-is.
func (echo) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

func main() {
	eng, _ := maws.NewEngine(echo{}, maws.EngineOptions{})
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

c.WriteMessage(maws.Text, []byte("hello"))
typ, msg, err := c.ReadMessage()
```

`Dial` returns a client `*Conn` with the **same method set** as the server side — it just masks
outbound frames per RFC 6455. For TLS config, subprotocols, compression, a custom dialer, request
headers, or a handshake timeout, use a `Dialer`:

```go
d := &maws.Dialer{Subprotocols: []string{"chat"}, Compression: true, HandshakeTimeout: 10 * time.Second}
c, _, err := d.Dial(ctx, "wss://host/ws")
```

`Dialer.DialConn(ctx, nc, url)` runs the handshake over a `net.Conn` you already established (e.g. a
proxied or pre-TLS-wrapped connection).

## Drop-in migration (`mawscompat`)

Already using gorilla, coder, or gws? The `mawscompat/*` packages present each library's public API —
backed entirely by maws, **importing no third-party WebSocket dependency**. For the common
surface they are **near drop-in / source-compatible**: many apps migrate by changing a single
import, but some APIs differ or need small edits (see the divergences below). Both server and client
sides are covered.

| from | change the import to | divergences |
|------|----------------------|-------------|
| `github.com/gorilla/websocket` | `github.com/null-enjoyer/maws/mawscompat/gorilla` | [`gorilla/doc.go`](mawscompat/gorilla/doc.go) |
| `github.com/coder/websocket` | `github.com/null-enjoyer/maws/mawscompat/coder` | [`coder/doc.go`](mawscompat/coder/doc.go) |
| `github.com/lxzan/gws` | `github.com/null-enjoyer/maws/mawscompat/gws` | [`gws/doc.go`](mawscompat/gws/doc.go) |

```go
// before
import gorilla "github.com/gorilla/websocket"
// after — same Upgrader / Dialer / Conn calls, maws underneath
import gorilla "github.com/null-enjoyer/maws/mawscompat/gorilla"
```

The shims cover the common server + client surface (upgrade/dial, read/write, JSON helpers, close
codes, compression on/off). Some behaviors can't be matched on maws's core and are documented as
no-ops, defaults, or unsupported in each package's `doc.go`. The key divergences:

- **Inbound ping/pong/close callbacks never fire** — control frames are auto-handled by the core,
  so handlers registered for them are no-ops (all shims).
- **permessage-deflate is no-context-takeover only.**
- **gws** applies maws's same-origin origin policy by default.
- **gorilla**'s `Upgrade` `responseHeader` argument is accepted but dropped.

See each package's `doc.go` for the full per-library list.

## Benchmarks

[Benchmark harness and methodology](https://github.com/null-enjoyer/maws-bench).

## Autobahn conformance

maws ships a **faithful Go-native reproduction** of the
[Autobahn Testsuite](https://github.com/crossbario/autobahn-testsuite) catalog (§1–13, server role,
517 cases), checked byte-for-byte against the upstream cases (catalog in
[`internal/conformance/autobahn/CASES.md`](internal/conformance/autobahn/CASES.md)). It runs
in-process with no external dependencies and exercises **all three server runtimes** (blocking
`Conn`, push parser, epoll `Engine`) plus the client gate:

```
go test ./internal/conformance/autobahn/
```

The server result is **466 OK + 36 conformant declines + 15 informational, 0 fail**, identical
across all three runtimes. The 36 declines are the reduced-`server_max_window_bits`
permessage-deflate cases that the default stdlib `compress/flate` engine cannot emit — declining is
RFC 7692 §7.1.2-conformant.

The **client** runtime is held to the same bar by the inverted gate (`TestAutobahnClient`): the
§1–10 + §12 catalog (391 cases) driven by a raw fuzzingserver peer against the `Dialer`, **0 fail**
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

`package maws` exposes the deflate seam as exported type aliases — `FlateFactory`, `FlateWriter`,
`FlateReader` — and both `Upgrader` and `Dialer` carry a `FlateFactory` field. A **nil
`FlateFactory` selects the default: stdlib `compress/flate`**, which keeps the core
dependency-free. The `Engine` inherits the factory from its embedded `Upgrader`.

To opt into the faster [`klauspost/compress`](https://github.com/klauspost/compress) flate engine,
add the separate `compress/klauspost` module and supply its factory:

```go
import "github.com/null-enjoyer/maws/compress/klauspost"

up := maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
// same field on the client:
d := &maws.Dialer{Compression: true, FlateFactory: klauspost.Factory{}}
```

The wire output is identical RFC 1951 deflate either way — only the encoder implementation (and its
speed/allocation profile) changes.

## API surface (v1)

- `Upgrader{Subprotocols, OriginPatterns, Compression, MaxMessageSize, ReadBufferSize,
  WriteBufferSize}` + `Upgrade(w, r) (*Conn, error)` — server
- `Dialer{Subprotocols, Compression, MaxMessageSize, ReadBufferSize, WriteBufferSize, TLSConfig,
  NetDial, HandshakeTimeout, Header}` + `Dial(ctx, url) (*Conn, *http.Response, error)` ·
  `DialConn(ctx, nc, url)`; package-level `Dial` / `DefaultDialer`; `ErrBadHandshake` — client
- `Conn`: `ReadMessage` / `NextReader` (streaming) · `WriteMessage` / `NextWriter` · `Ping` ·
  `Close(code, reason)` / `CloseNow` · `SetReadDeadline` / `SetWriteDeadline` / `SetReadLimit` ·
  `Subprotocol` / `NetConn` (server and client)
- `CloseStatus(err) StatusCode` — the peer close code, or `StatusNoClose` (-1) for a self-detected
  failure or transport error
- `Engine`: `NewEngine(Handler, EngineOptions{Upgrader, Workers, WriteQueueLimit})` ·
  `Handler() http.Handler` · `Close` · `Count`; `Handler` / optional `OpenHandler` / `CloseHandler`

**Engine connection contract:** the `*Conn` delivered to a `Handler` is **write-only** (the Engine
drives reads and calls you) — its read methods and per-connection deadlines are not available; the
inbound size limit is fixed at upgrade by `EngineOptions.Upgrader.MaxMessageSize`. Handler callbacks
run on a shared event-loop goroutine and **must not block**; offload slow work and write back from
another goroutine (cross-goroutine writes are safe).

## Design

- **One protocol, two drivers.** Leaf codecs (`internal/frame` header+masking, `internal/utf8x`
  incremental UTF-8, `internal/pmd` deflate, `internal/httphead` handshake) are shared; the blocking
  `Conn` drives them pull-mode (`read.go`/`write.go`), the Engine drives the push-mode parser
  (`internal/proto`) over an epoll loop (`internal/epoll`, stdlib-only). A differential test pins the
  two paths to identical behavior.
- **Single-buffer, single-syscall framing**; in-place masking; power-of-two size-class buffer pool
  (`internal/pool`), plus a **bounded shared big-buffer free-list** (`internal/pool/bigpool.go`)
  that recycles multi-hundred-MiB reassembly buffers across messages (surviving the inter-message
  GC, unlike `sync.Pool`) under a fixed retained budget independent of connection count.
- **No `golang.org/x/sys`** — epoll uses the stdlib `syscall` package, so the core module stays
  dependency-free.

## License

[MIT](./LICENSE). Written from the RFC 6455 / RFC 7692 specifications.
