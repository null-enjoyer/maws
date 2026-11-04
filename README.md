# maws - Just Websocket Server

> Low-allocation, zero-dependency WebSockets for Go with blocking and epoll runtimes.

Development snapshot for the planned first release, **v0.1.0**. No version has been published
yet. The API may change before release.

[![CI](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml/badge.svg)](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

## Features

- Two selectable server runtimes over one protocol core: a goroutine-per-connection `Conn` and an
  opt-in epoll `Engine`.
- Allocation regression tests for uncompressed writes, reusable read buffers and streaming readers.
- RFC 6455 and RFC 7692 compliant, verified by an in-tree reproduction of the Autobahn Testsuite
  across every server code path and the client.
- Zero third-party dependencies: standard library plus `internal/` only (epoll uses `syscall`, not
  `golang.org/x/sys`).
- Pluggable permessage-deflate compression: stdlib `compress/flate` by default, with an optional
  `klauspost/compress` engine swap-in.
- Partial migration adapters for common `gorilla/websocket`, `coder/websocket`, and `lxzan/gws`
  call sites, backed entirely by maws.
- A client `Dialer` over the same codec, with TLS, subprotocols, and compression support.

## Table of Contents

- [Quick Start](#quick-start)
- [Runtimes](#runtimes)
- [Benchmarks](#benchmarks)
- [Usage & Examples](#usage--examples)
- [Compression](#compression)
- [Compatibility Adapters](#compatibility-adapters)
- [Contributing](#contributing)
- [License](#license)

## Quick Start

Requires Go 1.27.3+. While the project is unreleased, run the [examples](examples/) from a checkout.
After v0.1.0 is published, install it in your application with:

```sh
go get github.com/null-enjoyer/maws@v0.1.0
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

Both runtimes serve the same protocol through shared codecs, but expose different operational
contracts. Choose between them based on platform, I/O model, and connection scale.

### epoll

Opt-in event-loop runtime built for connection density: it holds many mostly-idle connections
without a goroutine apiece.

- Drives I/O from a fixed pool of shards, each one epoll instance plus a single event-loop goroutine
  (shard count defaults to `runtime.NumCPU()`). Each connection is pinned to one shard that owns all
  of its reads, parsing and callbacks. Writes from other goroutines are serialized separately.
- Idle epoll waits use a 100 ms timeout, providing periodic opportunities for runtime progress
  between blocking system calls. This mitigates the GC stop-the-world stall reported in
  [Go issue #81759](https://github.com/golang/go/issues/81759); it does not repair the runtime
  itself or guarantee a maximum GC pause. Explicit wakeups still handle pending work immediately.
- You implement `Handle(conn, typ, data)`, called once per reassembled message. Optional
  `HandleOpen` and `HandleClose` report connection lifecycle.
- The handler runs on the shared shard goroutine and must not block. Offload slow work and write
  back from another goroutine (cross-goroutine writes are safe). Copy callback data before retaining
  it for that work. Calls for different connections can run concurrently on different shards.
- The delivered `Conn` is write-only. Read methods return an error, deadline setters return an
  unsupported-operation error, and `SetReadLimit` / `SetCompressedReadLimit` are no-ops. Set the
  fixed inbound limits with `EngineOptions.Upgrader.MaxMessageSize` and
  `MaxCompressedMessageSize` before starting the Engine.
- Writes attempt an immediate nonblocking send and copy any unsent bytes into a bounded
  per-connection queue. `WriteMessage` consumes the supplied data before returning and reports
  queue admission errors synchronously. Exceeding `WriteQueueLimit` schedules teardown. A successful
  call does not mean the peer has received the message.
- `CloseNow` schedules teardown on the owning event loop without waiting for `HandleClose`.
  The callback may run before or after the call returns.
  `Engine.Close` waits for all shard loops and connection teardown to finish. Call it outside
  Engine callbacks so it does not wait for its own callback to return.
- Linux only: the `Engine` is built on epoll and the type does not exist on other platforms, so
  using it off Linux is a compile error rather than a silent behavior change. The blocking `Conn`
  is the portable path.
- Plaintext only: serve `ws://` directly and terminate TLS at a proxy. `Engine.Handler` rejects a
  TLS request rather than driving a `*tls.Conn`.

### Goroutine-per-connection

The default runtime: one goroutine per connection, a blocking API, and the full feature surface.

- You drive the connection from your own goroutine with `ReadMessage` / `WriteMessage`, or streaming
  `NextReader` / `NextWriter` for large messages.
- Per-connection deadlines and read limits are available, and the handler may
  block because it runs on your goroutine rather than a shared loop.
- One goroutine per connection is the cost model. It is the easiest to reason about, but memory
  scales with the connection count.
- Runs on every platform.

### When to choose which

| | epoll `Engine` | goroutine-per-conn `Conn` |
|---|---|---|
| **memory / conn** | low, no goroutine per connection | higher, one goroutine per connection |
| **application execution** | callbacks share shard loops and must not block | application owns the goroutines and may block |
| **connection count** | tens of thousands, mostly idle | low to moderate |
| **platform / transport** | Linux, plaintext `ws://` only | all, `ws://` and `wss://` |
| **best for** | presence, pub/sub, fan-out, idle density | request/response, per-message work (DB, business logic) |

Rule of thumb: start with `Conn` and move to the `Engine` only when idle-connection density is the
bottleneck. Both pass the same Autobahn conformance suite, so the choice never trades away protocol
correctness, but their application APIs are not feature-equivalent.

## Benchmarks

[Benchmark harness and methodology](https://github.com/null-enjoyer/maws-bench).

## Usage & Examples

Recipes past the Quick Start echo.

### Connection ownership and lifecycle

Use one reader goroutine per blocking `Conn`. `ReadMessage` returns caller-owned bytes;
`ReadMessageInto` can reuse your buffer, so retain its returned slice. A `NextReader` is valid only
until the next message-reading call. Advancing to the next message drains and validates any unread
part of the current one.

Writes are serialized, and `WriteMessage` no longer uses the supplied slice after it returns.
Only one streaming writer can remain open: `NextWriter` or `WriteMessage` finalizes the previous
writer. Coordinate application writers if a message must stay open across multiple calls.

A read error, including an observed read timeout, ends the read side permanently. Resetting a
deadline does not make a failed message resumable. `Ping` sends a ping but does not wait for a pong;
pings, pongs and peer close frames are processed while the blocking reader is running.

`Close(code, reason)` sends a close frame, or admits it to the Engine's outbound queue. It does not
wait for the peer's close reply or release the transport. Use `CloseNow` for transport teardown,
including in error paths. A graceful blocking close needs an active reader and a bounded deadline
before forcing `CloseNow`. Engine callback data belongs to the Engine and is valid only during
the callback; copy it before handing it to another goroutine.

### Echo & Broadcast

With compression disabled, `NextReader` / `NextWriter` relay a message through reusable buffers:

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

The inbound decoded-size cap defaults to 32 MiB. Change it at the handshake, or per connection on the
blocking `Conn`:

```go
upgrader := maws.Upgrader{MaxMessageSize: 64 * 1024 * 1024} // 64 MiB server cap (Dialer has the same field)
conn.SetReadLimit(64 * 1024 * 1024)                        // per connection, blocking Conn only
```

Compressed messages also have an independent 64 MiB budget for their encoded payload, excluding
frame headers and control frames. Set `Upgrader.MaxCompressedMessageSize` or
`Dialer.MaxCompressedMessageSize` at the handshake; non-positive values select the default. On a
blocking `Conn`, `SetCompressedReadLimit` changes this budget, and a non-positive value disables
it. `SetReadLimit` changes only the decoded-size cap. A larger decoded cap may require raising
the compressed budget too.

On the `Engine`, both setters are no-ops. Its limits are fixed at upgrade by
`EngineOptions.Upgrader.MaxMessageSize` and `MaxCompressedMessageSize`.

Reuse caller-owned storage with `ReadMessageInto`. Keep the returned slice because maws may grow
the buffer. The next call may overwrite the previous message view; on error, ignore the returned
slice:

```go
buf := make([]byte, 0, 64*1024+1)
for {
	typ, msg, err := conn.ReadMessageInto(buf)
	if err != nil {
		return
	}
	consume(typ, msg)
	buf = msg[:0]
}
```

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
	rm.mu.Lock()
	peers := make([]*maws.Conn, 0, len(rm.conns))
	for peer := range rm.conns {
		peers = append(peers, peer)
	}
	rm.mu.Unlock()

	// WriteMessage copies data before returning. Sequential admission preserves
	// this sender's callback order for every peer.
	for _, peer := range peers {
		if err := peer.WriteMessage(typ, data); err != nil {
			_ = peer.CloseNow()
		}
	}
	return nil
}
```

Each write either enters the peer's bounded queue or reports an admission error in the same call.
Concurrent senders may still interleave; add application sequencing if the room requires one
global order.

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

Client response parsing allows up to 64 KiB for the status line and headers, and 256 header
field occurrences. Continuation lines count toward the byte limit. Exceeding these limits
returns an error matching `ErrBadHandshake`; `ReadBufferSize` does not change the limits.
WebSocket frames following a valid response are preserved and use the message-size limits.

Both client and server limit each extension/subprotocol header family to 16 KiB of field
values, including one comma between repeated fields. Negotiation accepts at most 128
subprotocol tokens, 32 extensions and 128 extension parameters in total. Oversized lists
are rejected even when negotiation is disabled. Server rejection happens before hijacking
and returns HTTP 400 with a `HandshakeError`. The HTTP server's overall request-header
budget remains controlled by `http.Server.MaxHeaderBytes`.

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

Stop accepting new connections, wait for HTTP shutdown on the main goroutine, then tear down the
Engine. `Engine.Close` waits for its loops and `HandleClose` callbacks:

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()

server := &http.Server{Addr: ":8080", Handler: engine.Handler()}
serveErr := make(chan error, 1)
go func() { serveErr <- server.ListenAndServe() }()

var serveResult error
select {
case serveResult = <-serveErr:
case <-ctx.Done():
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := server.Shutdown(shutCtx); err != nil {
		_ = server.Close()
	}
	cancel()
	serveResult = <-serveErr
}

closeErr := engine.Close() // waits for all Engine teardown before main returns
if serveResult != nil && !errors.Is(serveResult, http.ErrServerClosed) {
	log.Fatal(serveResult)
}
if closeErr != nil {
	log.Fatal(closeErr)
}
```

For the blocking `Conn`, `http.Server.Shutdown` does not track hijacked WebSocket connections. Keep
your own registry: stop admitting connections, send a going-away close, force `CloseNow` at a
bounded deadline, and wait for handler cleanup. The runnable blocking and Engine examples under
[`examples/`](examples/) show both shutdown sequences.

See [`examples/`](examples/) for runnable echo, engine, client, chat, compression, and compat
programs.

## Compression

permessage-deflate (RFC 7692) is off by default. Enable it with `Upgrader.Compression = true` (or
`EngineOptions.Upgrader.Compression`, or `Dialer.Compression` on the client).

- Negotiates no context takeover in both directions, for bounded memory at scale.
- Enforces the `MaxMessageSize` cap on the decompressed payload, which bounds zip bombs.
- Buffers compressed payloads within the separate `MaxCompressedMessageSize` resource budget.
  DEFLATE permits arbitrarily many blocks, so no encoded-size bound follows from the decoded
  size. The default 64 MiB is a configurable memory policy.
- Compressed reads decode a complete message before returning its contents. Compressed
  `NextWriter` collects the plaintext until `Close`, then compresses it and sends one frame,
  falling back to raw data when compression does not shrink it. These paths use memory
  proportional to the message size. Writer storage up to 2 MiB is borrowed from shared pools
  and returned when the message completes; larger bodies are discarded. The mid-size pool's
  idle retention is capped at 256 MiB per process, separately from active message buffers.
- The DEFLATE codec is pluggable: both `Upgrader` and `Dialer` carry a `FlateFactory`, and a nil
  `FlateFactory` selects the default stdlib `compress/flate` (keeping the core dependency-free). The
  `Engine` inherits the factory from its embedded `Upgrader`.

`FlateFactory` has these methods:

```go
NewFlateWriter(level int) (maws.FlateWriter, error)
NewFlateReader() maws.FlateReader
```

Writers must support `Reset(io.Writer)` and readers `Reset(io.Reader, []byte)`. maws pools and resets
the returned codec objects across messages. Reuse one stable, comparable factory value (commonly a
pointer) to share its pool. Non-comparable factory values receive an unshared pool.

To use the optional [`klauspost/compress`](https://github.com/klauspost/compress) engine, add the
separate module and supply its factory. All maws modules require Go 1.27.3+. After the first release:

```
go get github.com/null-enjoyer/maws/compress/klauspost@v0.1.0
```

```go
// maws adapter module; pulls in klauspost/compress transitively
import "github.com/null-enjoyer/maws/compress/klauspost"

upgrader := maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
dialer := &maws.Dialer{Compression: true, FlateFactory: klauspost.Factory{}}
```

Both implementations produce interoperable RFC 1951 streams. Their compressed bytes and resource
profiles may differ.

## Compatibility Adapters

The `compat/*` packages cover common migration paths, not complete drop-in replacements. Validate
the methods and behavior your application relies on before changing imports. The matrix records
the upstream versions defining each adapter's supported contract. Current benchmark dependency
versions are recorded separately in [bench/go.mod](bench/go.mod).

| upstream version | adapter | prominent limitations |
|------------------|---------|-----------------------|
| `gorilla/websocket` v1.5.3 | `github.com/null-enjoyer/maws/compat/gorilla` | Ping, pong, and close handlers are not called; upgrade response headers are dropped; unsolicited pong writes are unsupported; close errors omit reason text. [Full contract](compat/gorilla/doc.go) |
| `coder/websocket` v1.8.13 | `github.com/null-enjoyer/maws/compat/coder` | Ping/pong callbacks are not called; `Ping` returns after writing and does not wait for pong; `Close` sends a close frame then tears down without waiting for the peer. [Full contract](compat/coder/doc.go) |
| `lxzan/gws` v1.10.0 | `github.com/null-enjoyer/maws/compat/gws` | Ping/pong callbacks are not called; async APIs execute synchronously; outbound pong is unsupported; `WriteClose` tears down immediately. [Full contract](compat/gws/doc.go) |

```go
// before
import gorilla "github.com/gorilla/websocket"
// after - for the common calls covered by the adapter
import gorilla "github.com/null-enjoyer/maws/compat/gorilla"
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to build, test, and submit changes. Report security issues
privately per [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE).
