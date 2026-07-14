# maws examples

| Example | What it shows | Run | Port | Connect |
|---------|--------------|-----|------|---------|
| [echo](echo/) | Blocking `Upgrader` + `NextReader`/`NextWriter` streaming echo; graceful shutdown | `go run ./examples/echo` | 9001 | `websocat ws://localhost:9001` |
| [engine](engine/) | Epoll `Engine` with `OpenHandler`/`CloseHandler`; graceful shutdown (Linux only) | `go run ./examples/engine` | 9002 | `websocat ws://localhost:9002` |
| [client](client/) | `maws.Dial` + `Dialer` (subprotocols, compression, handshake timeout); send/recv/close | `go run ./examples/echo` then `go run ./examples/client` | - | connects to :9001 |
| [chat](chat/) | Engine broadcast: cross-goroutine writes, fan-out, copy-before-goroutine (Linux only) | `go run ./examples/chat` | 9003 | `websocat ws://localhost:9003` (open multiple tabs) |
| [compat](compat/) | One-import-swap from `gorilla/websocket` to `compat/gorilla` | `go run ./examples/compat` | 9004 | `websocat ws://localhost:9004` |
| [compression](compression/) | `Upgrader{Compression:true}` permessage-deflate echo (stdlib flate) | `go run ./examples/compression` | 9005 | `websocat -t ws://localhost:9005` |

## Quick start

```sh
# terminal 1 - blocking echo (also used by examples/client)
go run ./examples/echo

# terminal 2 - connect and type messages
websocat ws://localhost:9001
```

## Client example

The `examples/client` program requires the echo server to be running first:

```sh
# terminal 1
go run ./examples/echo

# terminal 2
go run ./examples/client
```

## Chat broadcast

Open several connections at once - every message sent by one client is
broadcast to all others:

```sh
go run ./examples/chat &

websocat ws://localhost:9003   # terminal A
websocat ws://localhost:9003   # terminal B
```

## Optional klauspost compression engine

`examples/compression` uses the dependency-free stdlib default. To opt in to the
faster `klauspost/compress` engine, add the separate
`github.com/null-enjoyer/maws/compress/klauspost` submodule and pass its factory:
`maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}`. Keeping it a
separate module means the root stays dependency-free.
