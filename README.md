# maws

**Faster-than-light WebSocket for Go** — a fast, low-allocation RFC 6455 / RFC 7692
WebSocket **server** with two runtimes over one protocol core:

- a **blocking `Conn`** (goroutine-per-connection) — the easy, throughput-leading default, and
- an opt-in **epoll `Engine`** (event-driven, no goroutine per connection) — for event-loop
  throughput and 1M-idle-connection memory scale.

Both pass the **full Autobahn Testsuite** (§1–13, including permessage-deflate). The library has
**zero third-party dependencies** (stdlib + `internal/` only).

```go
import ws "github.com/nickeodash/maws"
```

> Status: M0–M6 complete. Autobahn §1–13 green on all runtimes; benchmarked vs
> gorilla/coder/gws; adversarially reviewed (see `.spec/maws/`).

## Why another WebSocket library?

The sibling library [gorillax](https://github.com/nickeodash/gorillax) is the *drop-in gorilla
replacement*. **maws is the performance-first one** — it owns its API (no gorilla-compat
baggage) and ships an epoll event loop the goroutine-per-conn model can't match at scale.

## Install

```
go get github.com/nickeodash/maws
```

Go 1.25+. The epoll `Engine` is Linux-only; on other platforms it transparently falls back to a
goroutine-per-connection runtime with the identical handler contract.

## Quick start

### Blocking server (the default)

```go
var up = ws.Upgrader{} // same-origin by default; set OriginPatterns / Compression as needed

func handler(w http.ResponseWriter, r *http.Request) {
	c, err := up.Upgrade(w, r)
	if err != nil {
		return // Upgrade already wrote the HTTP error
	}
	defer c.CloseNow()
	for {
		typ, msg, err := c.ReadMessage()
		if err != nil {
			return // peer closed (ws.CloseStatus(err)) or a transport error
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
func (echo) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

func main() {
	eng, _ := ws.NewEngine(echo{}, ws.EngineOptions{})
	http.Handle("/ws", eng.Handler()) // upgrades, then the loop drives I/O
	http.ListenAndServe(":8080", nil)
}
```

## Performance

[Benchmark harness and methodology](https://github.com/null-enjoyer/maws-bench).

## Autobahn conformance

maws passes the full [Autobahn Testsuite](https://github.com/crossbario/autobahn-testsuite)
**§1–13** (server role, 517 cases): **466 OK + 36 conformant declines + 15 informational, 0 fail**,
identical across all three runtimes (blocking `Conn`, push parser, epoll `Engine`). The 36 declines
are the reduced-`server_max_window_bits` permessage-deflate cases that stdlib `compress/flate`
cannot emit — declining is RFC 7692 §7.1.2-conformant.

Because Docker is not always available, conformance runs as a **faithful Go-native reproduction** of
the fuzzingclient (`conformance/autobahn`, byte-exact catalog in `CASES.md`), runnable with no
external dependencies:

```
go test ./conformance/autobahn/        # all three runtimes, ~5s
```

The official `crossbario/autobahn-testsuite` Docker harness is also wired
(`conformance/autobahn/config/`, server = `examples/echo`) and regenerates the same verdict where
Docker is available.

## permessage-deflate (RFC 7692)

Off by default; enable with `Upgrader.Compression = true` (or `EngineOptions.Upgrader.Compression`).
maws negotiates **no context takeover** in both directions (bounded memory at scale), compresses
non-empty text/binary messages, and enforces a zip-bomb cap on the *decompressed* size
(`MaxMessageSize`).

## API surface (v1, server-only)

- `Upgrader{Subprotocols, OriginPatterns, Compression, MaxMessageSize, ReadBufferSize,
  WriteBufferSize}` + `Upgrade(w, r) (*Conn, error)`
- `Conn`: `ReadMessage` / `NextReader` (streaming) · `WriteMessage` / `NextWriter` · `Ping` ·
  `Close(code, reason)` / `CloseNow` · `SetReadDeadline` / `SetWriteDeadline` / `SetReadLimit` ·
  `Subprotocol` / `NetConn`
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
  two paths to identical behavior; see `.spec/maws/arch.md` for the full decision record.
- **Single-buffer, single-syscall framing**; in-place masking; power-of-two size-class buffer pool
  (`internal/pool`), plus a **bounded shared big-buffer free-list** (`bigpool.go`) that recycles
  multi-hundred-MiB reassembly buffers across messages (surviving the inter-message GC, unlike
  `sync.Pool`) under a fixed retained budget independent of connection count.
- **No `golang.org/x/sys`** — epoll uses the stdlib `syscall` package, so the module stays
  dependency-free.

## License

BSD-2-Clause (planned). Clean-room from RFC 6455 / RFC 7692; protocol internals adapted from the
same author's gorillax.
