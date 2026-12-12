<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img src="docs/assets/logo.svg" alt="maws" width="240" height="176">
  </picture>
</p>

# Multi-Architecture WebSocket Server

maws is a high-performance WebSocket server and client written in pure Go.
The server offers a blocking `Conn` API and an event-driven `Engine` built on
Linux epoll. Both integrate with `net/http` and support permessage-deflate
without third-party dependencies.

[![CI](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml/badge.svg)](https://github.com/null-enjoyer/maws/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/null-enjoyer/maws.svg)](https://pkg.go.dev/github.com/null-enjoyer/maws)
[![Coverage](https://codecov.io/gh/null-enjoyer/maws/branch/main/graph/badge.svg)](https://app.codecov.io/gh/null-enjoyer/maws)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

## Features

- Upgrade HTTP connections with `net/http` or serve WebSockets on a dedicated TCP listener.
- Connect to `ws://` and `wss://` servers with the [client Dialer](#client).
- Stream messages with `NextReader` and `NextWriter`, or reuse buffers with `ReadMessageInto`.
- [Broadcast](#echo--broadcast) a `PreparedMessage` across connections with cached compression.
- Enable [permessage-deflate](#compression) with `compress/flate` or a custom outgoing compressor.
- Check RFC 6455 and RFC 7692 behavior with the [Autobahn conformance suite](internal/conformance/autobahn/README.md).

## Table of Contents

- [Quick Start](#quick-start)
- [Runtimes](#runtimes)
- [Benchmarks](#benchmarks)
- [Usage & Examples](#usage--examples)
- [Compression](#compression)
- [Contributing](#contributing)
- [License](#license)

## Quick Start

Requires Go 1.27.5+. Install it in your application with:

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
				return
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
	"net"
	"net/http"

	"github.com/null-enjoyer/maws"
)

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

	http.Handle("/ws", engine.Handler())
	http.ListenAndServe(":8080", nil)
}

// Alternative to the HTTP calls in main
func serveTCP(engine *maws.Engine) error {
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		return err
	}
	return engine.Serve(listener)
}
```

## Runtimes

Both runtimes share the protocol codecs. Start with `Conn` unless you need the connection density
of `Engine`.

### epoll

Use `Engine.Handler()` with an HTTP server and middleware. Use `Engine.Serve(listener)`
for a dedicated plaintext WebSocket listener.

- Linux and plaintext `ws://` only. Terminate TLS at a proxy.
- Callbacks must not block and may run concurrently for different connections. Copy message data
  before retaining it beyond the callback.
- Connections are write-only, without per-connection deadlines. Configure read limits through
  `EngineOptions.Upgrader` before starting the Engine.
- Exceeding `WriteQueueLimit` closes the connection. Successful writes do not confirm peer delivery.
- `CloseNow` schedules teardown without waiting for `HandleClose`.
- `Workers` defaults to `runtime.NumCPU` (the process CPU affinity). Each worker holds a 2 MiB read
  buffer in live heap. Tune the count against throughput, tail latency and CPU usage for your workload.

### Goroutine-per-connection

The default blocking API supports `ReadMessage` / `WriteMessage`, streaming
`NextReader` / `NextWriter`, per-connection deadlines and read limits.

### When to choose which

| | epoll `Engine` | goroutine-per-conn `Conn` |
|---|---|---|
| **memory / conn** | low, no goroutine per connection | higher, one goroutine per connection |
| **application execution** | callbacks share shard loops and must not block | application owns the goroutines and may block |
| **connection count** | tens of thousands, mostly idle | low to moderate |
| **platform / transport** | Linux, plaintext `ws://` only | all, `ws://` and `wss://` |
| **best for** | presence, pub/sub, fan-out, idle density | request/response, per-message work (DB, business logic) |

## Benchmarks

| Setup | Value |
|---|---|
| Processor | AMD Ryzen 9 9950X, 16 cores / 32 threads |
| Memory | 60.2 GiB reported by the OS |
| OS | NixOS 26.11, Linux 7.3.5, x86-64 |
| Go version | 1.27.4 |
| maws source | Recorded revision `1cc88c7`; source fingerprint in the reports |
| Compared libraries | fib 1.8.0, gws 1.10.2, gorilla 1.5.3, nbio 1.7.2 |
| Runtime | `GOGC=100`; latency uses 16 logical CPUs per process, other shown workloads share all 32 |
| Transport | Uncompressed WebSocket over loopback TCP, HTTP upgrade |
| Measured | 2026-11-25–26 |

The latency workload pins server and load generator to separate groups of eight physical cores,
with `GOMAXPROCS=16` each. The other workloads shown use `GOMAXPROCS=32` in both processes.
Engine uses its default worker count, with spinning disabled. Server TCP keepalive is disabled.
The shown 256 KiB echo uses the `baseline` client; small-message cells use `small-buffered`.
Broadcast uses serial `WriteMessage` fan-out.

![Connection memory, echo throughput, roundtrip latency, broadcast and churn](https://raw.githubusercontent.com/null-enjoyer/maws-bench/d6c322fccde1d933815fe089989450e16c01e362/reports/2026-11-26/benchmarks.gif)

[Benchmark reports and data](https://github.com/null-enjoyer/maws-bench/tree/main/reports/2026-11-26)
include compression, direct admission and prepared-message fan-out as separate configurations.
See the [harness and methodology](https://github.com/null-enjoyer/maws-bench) for workload definitions.

## Usage & Examples

### Connection ownership and lifecycle

- Use one reader goroutine per blocking `Conn`. `ReadMessage` returns caller-owned bytes.
- A `NextReader` expires on the next message-reading call.
- Writes are serialized. `WriteMessage` does not retain the supplied slice after returning.
- `NextWriter` or `WriteMessage` finalizes any open writer. Coordinate writers across calls when
  a streaming message must stay open.
- A read error, including an observed timeout, permanently ends the read side.
- `Ping` sends without waiting. `PingContext(ctx)` waits for a matching pong. Keep a reader
  running on blocking connections, and call `PingContext` outside callbacks.
- `SetPongHandler` observes replies. `SetPingHandler` replaces the automatic reply and can use
  `Pong` to respond. Engine handlers may implement `PingHandler` and `PongHandler`.
- `Close` sends a close frame without waiting for a reply or closing the transport.
  Use `CloseNow` to tear down the connection.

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
upgrader := maws.Upgrader{MaxMessageSize: 64 * 1024 * 1024}
conn.SetReadLimit(64 * 1024 * 1024)
```

Compressed input has a separate 64 MiB limit. Configure `MaxCompressedMessageSize` on the
`Upgrader` or `Dialer`, or call `SetCompressedReadLimit` on a blocking `Conn`.
Increasing the decoded-size limit does not increase the compressed-input limit.

On the `Engine`, both setters are no-ops. Its limits are fixed at upgrade by
`EngineOptions.Upgrader.MaxMessageSize` and `MaxCompressedMessageSize`.

Reuse storage with `ReadMessageInto`. Keep the returned slice and consume it before reusing the
buffer. Ignore the slice on error:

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

For server fan-out, prepare a message once and reuse it across connections:

```go
message, err := maws.NewPreparedMessage(maws.Text, payload)
if err != nil {
	return err
}
for _, conn := range subscribers {
	if err := conn.WritePreparedMessage(message); err != nil {
		conn.CloseNow()
	}
}
```

`NewPreparedMessage` copies the payload. The result is immutable and safe for concurrent use by
server connections. Compressed frames are cached for up to four compressor/level configurations;
non-comparable factories and further configurations compress per write. Client connections cannot
use prepared messages because each client frame requires a fresh mask.

For ordered Engine broadcast with bounded queues, see [the chat example](examples/chat/main.go).

### Client

```go
conn, _, err := maws.Dial(ctx, "wss://echo.example.com/ws")
if err != nil {
	log.Fatal(err)
}
defer conn.CloseNow()

if err := conn.WriteMessage(maws.Text, []byte("hello")); err != nil {
	log.Fatal(err)
}
typ, msg, err := conn.ReadMessage()
```

Use `Dialer` to configure the connection:

```go
dialer := &maws.Dialer{
	Subprotocols:     []string{"chat"},
	Compression:      true,
	HandshakeTimeout: 10 * time.Second,
}
conn, _, err := dialer.Dial(ctx, "wss://host/ws")
```

Use `dialer.DialConn(ctx, netConn, url)` with an established `net.Conn`.
For reconnection, close the prior connection with `CloseNow` and redial with bounded backoff.

### Graceful Shutdown

For Engine with `net/http`, stop admission, await HTTP shutdown, then await `Engine.Close` outside callbacks.
With `Engine.Serve`, `Engine.Close` also closes listeners and pending handshakes.
See [the Engine example](examples/engine/main.go).

For blocking connections, `http.Server.Shutdown` does not close WebSockets. Track them, stop
admission, send a going-away close with readers active, force `CloseNow` at a deadline, and await
handler cleanup. See [the blocking example](examples/echo/main.go).

See [`examples/`](examples/) for runnable echo, engine, client, chat and compression
programs.

## Compression

permessage-deflate (RFC 7692) is off by default. Enable it with `Upgrader.Compression = true` (or
`EngineOptions.Upgrader.Compression`, or `Dialer.Compression` on the client).

- No context takeover in either direction.
- `MaxMessageSize` limits decoded data. `MaxCompressedMessageSize` limits compressed input.
- Compressed reads and writes buffer whole messages, using memory proportional to message size.
  Close a compressed `NextWriter` to send its message.
- Incoming messages are always decoded by the built-in strict inflater.
- `FlateFactory` selects the compressor for outgoing messages. A nil factory selects stdlib
  `compress/flate`. Set it on `Upgrader` or `Dialer`. Engine uses
  `EngineOptions.Upgrader.FlateFactory`.

`FlateFactory` has one method:

```go
NewFlateWriter(level int) (maws.FlateWriter, error)
```

Writers must support `Reset(io.Writer)`, `Write` and a `Flush` that emits a sync-flush marker.
They must finish in memory without blocking or writing to connections. Prepared-message writes
with the same compression configuration wait for the shared compression result.

To compress with [`klauspost/compress`](https://github.com/klauspost/compress), copy
[klauspost.go](examples/compression/testdata/klauspost/klauspost.go) into your application's `internal/klauspost`
package and add its dependency:

```
go get github.com/klauspost/compress@v1.20.4
```

```go
import "your/module/internal/klauspost"

upgrader := maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}
dialer := &maws.Dialer{Compression: true, FlateFactory: klauspost.Factory{}}
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to build, test, and submit changes. Report security issues
privately per [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE).
