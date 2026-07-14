# maws

> Fast, low-allocation, zero-dependency, dual-runtime WebSockets for Go.

[![CI](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml/badge.svg)](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/null-enjoyer/maws.svg)](https://pkg.go.dev/github.com/null-enjoyer/maws)
[![Go Report Card](https://goreportcard.com/badge/github.com/null-enjoyer/maws)](https://goreportcard.com/report/github.com/null-enjoyer/maws)
[![Autobahn](https://img.shields.io/badge/Autobahn-passing-brightgreen)](internal/conformance/autobahn/README.md)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![Latest release](https://img.shields.io/github/v/release/null-enjoyer/maws?sort=semver)](https://github.com/null-enjoyer/maws/releases)

## Features

- Two selectable server runtimes over one protocol core: a goroutine-per-connection `Conn` and an
  opt-in epoll `Engine`.
- Fast, low-allocation hot path: 0 allocs/op for `WriteMessage`, 1 alloc/op for streaming
  `NextReader`, enforced on every CI run.
- RFC 6455 and RFC 7692 compliant, verified by an in-tree reproduction of the Autobahn Testsuite
  across every server code path and the client.
- Zero third-party dependencies: standard library plus `internal/` only (epoll uses `syscall`, not
  `golang.org/x/sys`).
- Pluggable permessage-deflate compression: stdlib `compress/flate` by default, with an optional
  `klauspost/compress` engine swap-in.
- Drop-in adapters for `gorilla/websocket`, `coder/websocket`, and `lxzan/gws`, backed entirely by
  maws.
- A client `Dialer` over the same codec, with TLS, subprotocols, and compression support.

## Table of Contents

- [Quick Start](#quick-start)
- [Runtimes](#runtimes)
- [Benchmarks](#benchmarks)
- [Usage & Examples](#usage--examples)
- [Compression](#compression)
- [Adapters (Drop-in Replacement)](#adapters-drop-in-replacement)
- [Contributing](#contributing)
- [License](#license)

## Quick Start

Requires Go 1.24+.

```
go get github.com/null-enjoyer/maws
```

Serve an echo with the goroutine-per-connection `Conn` (the default):

```go
package main

import (
	"net/http"

	"github.com/null-enjoyer/maws"
)

func main() {
	var upgrader maws.Upgrader // same-origin by default
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r)
		if err != nil {
			return // Upgrade already wrote the HTTP error
		}
		defer conn.CloseNow()
		for {
			typ, msg, err := conn.ReadMessage()
			if err != nil {
				return // peer closed or transport error
			}
			if err := conn.WriteMessage(typ, msg); err != nil {
				return
			}
		}
	})
	http.ListenAndServe(":8080", nil)
}
```

Or serve the same echo with the opt-in epoll `Engine`:

```go
package main

import (
	"log"
	"net/http"

	"github.com/null-enjoyer/maws"
)

// echo runs on a shared event-loop goroutine: it must not block, and data is
// valid only until Handle returns. WriteMessage copies, so echoing is safe.
type echo struct{}

func (echo) Handle(conn *maws.Conn, typ maws.MessageType, data []byte) error {
	return conn.WriteMessage(typ, data)
}

func main() {
	engine, err := maws.NewEngine(echo{}, maws.EngineOptions{})
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()
	http.Handle("/ws", engine.Handler()) // upgrade, then the loop drives I/O
	http.ListenAndServe(":8080", nil)
}
```

## Runtimes

Both runtimes serve the same protocol through the same codec. They differ only in the concurrency
model, so the choice is about connection scale, not features.

### epoll

Opt-in event-loop runtime built for connection density: it holds many mostly-idle connections
without a goroutine apiece.

- Drives I/O from a fixed pool of shards, each one epoll instance plus a single event-loop goroutine
  (shard count defaults to `runtime.NumCPU()`). Each connection is pinned to one shard that owns all
  of its reads, parsing, dispatch, and writes.
- You implement `Handle(conn, typ, data)`, called once per reassembled message. Optional
  `HandleOpen` and `HandleClose` report connection lifecycle.
- The handler runs on the shared shard goroutine and must not block. Offload slow work and write
  back from another goroutine (cross-goroutine writes are safe).
- The delivered `Conn` is write-only. The loop owns reads, so there are no read methods and no
  per-connection deadline. Use an app-side idle timer plus `CloseNow` instead.
- Linux only: the `Engine` is built on epoll and the type does not exist on other platforms, so
  using it off Linux is a compile error rather than a silent behavior change. The blocking `Conn`
  is the portable path.

### Goroutine-per-connection

The default runtime: one goroutine per connection, a blocking API, and the full feature surface.

- You drive the connection from your own goroutine with `ReadMessage` / `WriteMessage`, or streaming
  `NextReader` / `NextWriter` for large messages.
- Everything is available: per-connection `SetReadDeadline` and `SetReadLimit`, and the handler may
  block because it runs on your goroutine rather than a shared loop.
- One goroutine per connection is the cost model. It is the easiest to reason about, but memory
  scales with the connection count.
- Runs on every platform.

### When to choose which

| | epoll `Engine` | goroutine-per-conn `Conn` |
|---|---|---|
| **memory / conn** | low, no goroutine per connection | higher, one goroutine per connection |
| **latency** | stays low as connection count grows | lowest per-message overhead at moderate counts |
| **connection count** | tens of thousands, mostly idle | low to moderate |
| **platform** | Linux only | all |
| **best for** | presence, pub/sub, fan-out, idle density | request/response, per-message work (DB, business logic) |

Rule of thumb: start with `Conn` and move to the `Engine` only when idle-connection density is the
bottleneck. Both pass the same Autobahn conformance suite, so the choice never trades away protocol
correctness.

## Benchmarks

[Benchmark harness and methodology](https://github.com/null-enjoyer/maws-bench).

## Usage & Examples

Recipes past the Quick Start echo.

### Echo & Broadcast

Stream a message instead of buffering it whole. `NextReader` / `NextWriter` relay a payload of any
size with bounded memory:

```go
for {
	typ, reader, err := conn.NextReader()
	if err != nil {
		return
	}
	writer, err := conn.NextWriter(typ)
	if err != nil {
		return
	}
	if _, err := io.Copy(writer, reader); err != nil {
		return
	}
	if err := writer.Close(); err != nil { // Close flushes the final frame
		return
	}
}
```

The inbound size cap defaults to 32 MiB. Change it at the handshake, or per connection on the
blocking `Conn`:

```go
upgrader := maws.Upgrader{MaxMessageSize: 64 * 1024 * 1024} // 64 MiB server cap (Dialer has the same field)
conn.SetReadLimit(64 * 1024 * 1024)                        // per connection, blocking Conn only
```

On the `Engine`, `SetReadLimit` is a no-op. Its limit is fixed at upgrade by
`EngineOptions.Upgrader.MaxMessageSize`.

Broadcast with the `Engine`. `HandleOpen` and `HandleClose` maintain the live connection set, and
`Handle` fans each message out to every peer:

```go
type room struct {
	mu    sync.Mutex
	conns map[*maws.Conn]struct{}
}

func (rm *room) HandleOpen(conn *maws.Conn) {
	rm.mu.Lock()
	rm.conns[conn] = struct{}{}
	rm.mu.Unlock()
}

func (rm *room) HandleClose(conn *maws.Conn, err error) {
	rm.mu.Lock()
	delete(rm.conns, conn)
	rm.mu.Unlock()
}

func (rm *room) Handle(conn *maws.Conn, typ maws.MessageType, data []byte) error {
	msg := bytes.Clone(data) // data is valid only during this call, so copy it to retain

	rm.mu.Lock()
	peers := make([]*maws.Conn, 0, len(rm.conns))
	for peer := range rm.conns {
		peers = append(peers, peer)
	}
	rm.mu.Unlock()

	// Each Conn serializes its own writes, so writing to distinct peers
	// concurrently is safe.
	for _, peer := range peers {
		go peer.WriteMessage(typ, msg)
	}
	return nil
}
```

### Client

Dial with the package-level helper for the common case, or a `Dialer` when you need TLS config,
subprotocols, compression, or a handshake timeout.

```go
conn, resp, err := maws.Dial(ctx, "wss://echo.example.com/ws")
if err != nil {
	// errors.Is(err, maws.ErrBadHandshake) on a non-101 response. resp holds it for inspection.
	log.Fatal(err)
}
defer conn.CloseNow()

if err := conn.WriteMessage(maws.Text, []byte("hello")); err != nil {
	log.Fatal(err)
}
typ, msg, err := conn.ReadMessage()
```

A `Dialer` exposes the knobs `Dial` hides. Its `Conn` has the same method set as the server side and
just masks outbound frames per RFC 6455:

```go
dialer := &maws.Dialer{
	Subprotocols:     []string{"chat"}, // app protocols offered in Sec-WebSocket-Protocol, preferred first
	Compression:      true,             // offer permessage-deflate
	HandshakeTimeout: 10 * time.Second, // bound the handshake
}
conn, _, err := dialer.Dial(ctx, "wss://host/ws")

// conn.Subprotocol() reports the protocol the server selected, or "" if none matched.
```

Use `dialer.DialConn(ctx, netConn, url)` to run the handshake over a `net.Conn` you already
established (a proxied or pre-TLS-wrapped connection).

Reconnection is an application concern. Redial on a read error, ideally with backoff:

```go
for {
	conn, _, err := maws.Dial(ctx, url)
	if err != nil {
		time.Sleep(backoff) // grow and cap between attempts
		continue
	}
	serve(conn) // read and write until the connection drops
	conn.CloseNow()
}
```

### Graceful Shutdown

Stop accepting new connections, drain the in-flight ones, then tear down. With the `Engine`,
`Shutdown` closes the listener and `Close` closes every live connection:

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()

server := &http.Server{Addr: ":8080", Handler: engine.Handler()}
go func() {
	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server.Shutdown(shutCtx) // stop accepting new HTTP connections
	engine.Close()           // close every live connection and stop the loop
}()
if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
	log.Fatal(err)
}
```

For the blocking `Conn`, `http.Server.Shutdown` does not track hijacked WebSocket connections. Keep
your own registry (or a `sync.WaitGroup`) and `Close` each connection to drain it.

See [`examples/`](examples/) for runnable echo, engine, client, chat, compression, and compat
programs.

## Compression

permessage-deflate (RFC 7692) is off by default. Enable it with `Upgrader.Compression = true` (or
`EngineOptions.Upgrader.Compression`, or `Dialer.Compression` on the client).

- Negotiates no context takeover in both directions, for bounded memory at scale.
- Enforces the `MaxMessageSize` cap on the decompressed payload, which bounds zip bombs.
- The DEFLATE codec is pluggable: both `Upgrader` and `Dialer` carry a `FlateFactory`, and a nil
  `FlateFactory` selects the default stdlib `compress/flate` (keeping the core dependency-free). The
  `Engine` inherits the factory from its embedded `Upgrader`.

To use the faster [`klauspost/compress`](https://github.com/klauspost/compress) engine, add the
separate module and supply its factory:

```
go get github.com/null-enjoyer/maws/compress/klauspost
```

```go
// maws adapter module; pulls in klauspost/compress transitively
import "github.com/null-enjoyer/maws/compress/klauspost"

upgrader := maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
dialer := &maws.Dialer{Compression: true, FlateFactory: klauspost.Factory{}}
```

The wire output is byte-for-byte identical RFC 1951 deflate either way. Only the encoder
implementation and its speed and allocation profile change.

## Adapters (Drop-in Replacement)

The `compat/*` packages present another library's public API backed entirely by maws, so migrating is
often a single import swap. Behaviors that maws's core cannot match are documented in each package's
`doc.go`.

| from | change the import to | divergences |
|------|----------------------|-------------|
| `github.com/gorilla/websocket` | `github.com/null-enjoyer/maws/compat/gorilla` | [`compat/gorilla/doc.go`](compat/gorilla/doc.go) |
| `github.com/coder/websocket` | `github.com/null-enjoyer/maws/compat/coder` | [`compat/coder/doc.go`](compat/coder/doc.go) |
| `github.com/lxzan/gws` | `github.com/null-enjoyer/maws/compat/gws` | [`compat/gws/doc.go`](compat/gws/doc.go) |

```go
// before
import gorilla "github.com/gorilla/websocket"
// after - same Upgrader / Dialer / Conn calls, maws underneath
import gorilla "github.com/null-enjoyer/maws/compat/gorilla"
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to build, test, and submit changes. Report security issues
privately per [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE).
