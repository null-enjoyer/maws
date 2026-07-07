# Pull Request

## Summary

<!-- One paragraph describing what this PR does and why. -->

## Checklist

### Build

- [ ] `go build ./...` passes on the root module
- [ ] Cross-platform build passes: `GOOS=darwin go build ./...`
- [ ] Cross-platform build passes: `GOOS=windows go build ./...`

### Code quality

- [ ] `go vet ./...` - no warnings
- [ ] `gofmt -l .` - empty output (all files are gofmt-clean)

### Tests

- [ ] `go test ./...` - all tests pass
- [ ] `go test -race ./...` - no data-race failures

### Module hygiene

- [ ] Root `go.mod` has no new `require` lines (library must stay dependency-free)

### Protocol changes (skip if no protocol code was touched)

- [ ] Autobahn conformance still reports 0 failures (`go test ./internal/conformance/autobahn/`)
- [ ] Differential test (`TestDifferentialPullVsPush` / `differential_test.go`) is green
- [ ] Both `read.go` and `internal/proto` updated consistently for any frame-format change

## Related issues

<!-- Closes #NNN -->
