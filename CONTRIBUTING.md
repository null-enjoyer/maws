# Contributing to maws

Thank you for your interest in contributing. Please read this guide before opening a pull request.

## Design

Before making structural changes, read the [Design](README.md#design) section of the README (the
"one protocol, two drivers" decision). The [AGENTS.md](AGENTS.md) file is the day-to-day operating
manual.

## Build and test

All of the following gates must pass before a pull request can be merged.

```sh
# Build for all supported targets
go build ./...
GOOS=darwin go build ./...
GOOS=windows go build ./...

# Static analysis
go vet ./...
gofmt -l .          # output must be empty

# Tests (includes Autobahn, differential, alloc, and contract suites)
go test ./...
go test -race ./...

# Dependency-free check - root module must have zero require lines
grep -E '^\s*require' go.mod   # must produce no output
```

Run the benchmark suite from its own module when touching hot paths:

```sh
cd bench && ./bench all --preset standard
```

## Hard rules

**Dependency-free core.** The root module (`github.com/null-enjoyer/maws`) must use only the Go
standard library and internal packages. The optional klauspost compression engine lives in the
separate `compress/klauspost` submodule and must never be imported by the root.

**Autobahn is the gate.** Any protocol change must keep Autobahn §1-13 green on all three server
runtimes (blocking `Conn`, push-parser, and epoll `Engine`) AND the client gate (`TestAutobahnClient`).
The required result is **466 OK + 36 conformant declines + 15 informational, 0 fail** for servers
and **0 fail** for the client (391 cases).

**Two state machines, one fix.** `read.go` (pull mode) and `internal/proto` (push mode) are separate
implementations of the same protocol. A protocol fix must be applied to both, and
`TestDifferentialPullVsPush` must stay green.

## Commit style

This repo uses [Conventional Commits](https://www.conventionalcommits.org/). Use a type prefix such
as `feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `chore:`, or `perf:`. Keep the subject line
under 72 characters.

