# Contributing to maws

Thank you for your interest in contributing. Please read this guide before opening a pull request.

## Design

Before making structural changes, read the [Runtimes](README.md#runtimes) section of the README (the
"one protocol, two drivers" decision).

## Build and test

Use Go 1.27.3 or newer, matching the minimum in all three `go.mod` files. With
`GOTOOLCHAIN=auto`, the Go command downloads a suitable toolchain when needed.

Use the golangci-lint version pinned in `Makefile` for lint checks. Benchmark report
client tests run with Node.js 26.12.1 in CI; set `BENCH_REQUIRE_CLIENT_TESTS=1` locally
to fail when Node is unavailable instead of skipping those checks.

All of the following gates must pass before a pull request can be merged.

```sh
# Build for all supported targets
go build ./...
GOOS=darwin go build ./...
GOOS=windows go build ./...

# Static analysis
go vet ./...
gofmt -l .          # output must be empty
make lint          # all three modules

# Tests (includes Autobahn, differential, alloc, and contract suites)
go test ./...
go test -race ./...

# Separate modules
(cd compress/klauspost && go build ./... && go vet ./... && go test ./... && go test -race ./...)
(cd bench && go build ./... && go vet ./... && BENCH_REQUIRE_CLIENT_TESTS=1 go test ./... && go test -race ./...)

# Dependency-free check - root module must have zero require lines
grep -E '^\s*require' go.mod   # must produce no output
```

Run the benchmark suite from its own module when touching hot paths:

```sh
cd bench && go build -o bench . && ./bench all --preset full
```

### Differential fuzzing

For bounded pull/push protocol fuzzing, run from the repository root:

```sh
GOMAXPROCS=4 go test . -run '^$' -fuzz '^FuzzDifferentialPullVsPush$' -fuzztime=10m -parallel=4
```

The target caps wire inputs at 8 KiB, decoded messages at 4 KiB and compressed
messages at 8 KiB. It compares messages, ping replies and terminal errors across
whole-message reads, streaming WriteTo, and whole/chunked push-parser feeds.
Go saves failing inputs under `testdata/fuzz/FuzzDifferentialPullVsPush/`.
Do not fuzz concurrently with performance measurements.

## Hard rules

**Dependency-free core.** The root module (`github.com/null-enjoyer/maws`) must use only the Go
standard library and internal packages. The optional klauspost compression engine lives in the
separate `compress/klauspost` submodule and must never be imported by the root.

**Autobahn is the gate.** Any protocol change must keep Autobahn §1-13 green on all three server
runtimes (blocking `Conn`, push-parser, and epoll `Engine`) and the client gate (`TestAutobahnClient`).
The required result is 466 OK + 36 conformant declines + 15 informational, 0 fail for servers
and 0 fail for the client (391 cases).

**Two state machines, one fix.** `read.go` (pull mode) and `internal/proto` (push mode) are separate
implementations of the same protocol. A protocol fix must be applied to both, and
`TestDifferentialPullVsPush` must stay green.


## Commit style

This repo uses [Conventional Commits](https://www.conventionalcommits.org/). Use a type prefix such
as `feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `chore:`, or `perf:`. Keep the subject line
under 72 characters.

