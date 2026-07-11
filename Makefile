.PHONY: build test race vet lint bench

# golangci-lint is an external binary, not a go.mod dependency. Keep this in
# sync with the pin in .github/workflows/ci.yml. Bump manually.
GOLANGCI_VERSION := v2.12.2

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

lint:
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found. Install $(GOLANGCI_VERSION): https://golangci-lint.run/welcome/install/"; exit 1; }
	golangci-lint run
	cd bench && golangci-lint run
	cd compress/klauspost && golangci-lint run

bench:
	go test -run=NONE -bench=. -benchmem ./...
