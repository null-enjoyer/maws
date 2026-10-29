# maws examples

Run these commands from the repository root with Go 1.27.3 or newer. The project is
unreleased; the examples build against the checked-out source. Engine and chat require Linux.

| Example | What it shows | Run | Port | Connect |
|---------|--------------|-----|------|---------|
| [echo](echo/) | Blocking `Upgrader` + streaming echo; bounded shutdown of hijacked connections | `go run ./examples/echo` | 9001 | `websocat ws://localhost:9001` |
| [engine](engine/) | Epoll `Engine` with callbacks and awaited shutdown (Linux only) | `go run ./examples/engine` | 9002 | `websocat ws://localhost:9002` |
| [client](client/) | `maws.Dial` + `Dialer` (subprotocols, compression, handshake timeout); send/recv/close | `go run ./examples/echo` then `go run ./examples/client` | - | connects to :9001 |
| [chat](chat/) | Ordered broadcast through bounded Engine write queues (Linux only) | `go run ./examples/chat` | 9003 | `websocat ws://localhost:9003` (open multiple tabs) |
| [compat](compat/) | Gorilla-compatible echo with same-origin checks and bounded shutdown | `go run ./examples/compat` | 9004 | `websocat ws://localhost:9004` |
| [compression](compression/) | Compressed echo with bounded shutdown of hijacked connections | `go run ./examples/compression` | 9005 | `websocat -t ws://localhost:9005` |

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
broadcast to all others. Back-to-back messages from one sender are admitted to
every peer's bounded Engine queue in order. A peer whose queue is full is closed:

```sh
go run ./examples/chat &

websocat ws://localhost:9003   # terminal A
websocat ws://localhost:9003   # terminal B
```

## Optional klauspost compression engine

`examples/compression` uses the dependency-free stdlib default. To opt in to the
alternative `klauspost/compress` engine, add the separate
`github.com/null-enjoyer/maws/compress/klauspost` submodule and pass its factory:
`maws.Upgrader{Compression: true, FlateFactory: klauspost.Factory{}}`. Keeping it a
separate module means the root stays dependency-free. Compressed reader/writer calls stage whole
messages; they do not provide constant-memory streaming for compressed data.
