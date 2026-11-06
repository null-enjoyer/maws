# Contributing to maws

Use Go 1.27.3+ and the golangci-lint version pinned in `Makefile`.

## Checks

```sh
go build ./...
GOOS=darwin go build ./...
GOOS=windows go build ./...
go vet ./...
gofmt -l .
make lint
go test ./...
go test -race ./...
```

`gofmt -l .` must produce no output.

For hot-path changes, run the microbenchmarks:

```sh
go test -run=NONE -bench=. -benchmem ./...
```

Comparative benchmarks: [maws-bench](https://github.com/null-enjoyer/maws-bench).

## Rules

- Keep `go.mod` free of `require` directives.
- Protocol changes must pass [conformance](internal/conformance/autobahn/README.md) for all three
  server runtimes and the client.
- Apply protocol fixes to both `read.go` and `internal/proto`. Keep
  `TestDifferentialPullVsPush` passing.
