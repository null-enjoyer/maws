# Autobahn conformance - maws server & client

maws is verified against an in-tree, stdlib-only reproduction of the
[Autobahn Testsuite](https://github.com/crossbario/autobahn-testsuite). It runs
entirely in-process (no Docker) and is the gate that runs in CI.

## Verdict

**Server gate** - the `fuzzingclient` catalog (§1-13, **517 cases**) driven
against the `examples/echo` server, run three times, once per runtime (blocking
`Conn`, push-mode parser, and epoll `Engine`):

> **466 OK + 36 conformant declines + 15 informational, 0 fail**

**Client gate** (`TestAutobahnClient`) - the same catalog inverted (§1-10 + §12
= **391 cases**), driven by a raw RFC 6455 *fuzzingserver* peer against the maws
`Dialer`:

> **0 fail**

The byte-exact catalog both gates check against is [`CASES.md`](CASES.md).

## Run it

```bash
# Full run - all 517 cases per runtime, including the 8/16 MiB §9 echoes,
# the §9.7/9.8 timing group, and the §12/13 permessage-deflate matrix.
go test -v -run TestAutobahn ./internal/conformance/autobahn/

# Fast run - skips the heavy (8/16 MiB and 1000x-message timing) cases.
go test -short -run TestAutobahn ./internal/conformance/autobahn/
```

The harness starts an `httptest.Server` whose handler is exactly `examples/echo`
(`maws.Upgrader{OriginPatterns: ["*"], Compression: true}`, streaming
`NextReader` -> `NextWriter` echo, `SetReadLimit(64<<20)`). A raw client - which
does not use `internal/frame` to send, so it can emit malformed frames - drives
each case and asserts the server's exact close behaviour: echo-OK + clean 1000,
protocol error -> 1002, invalid UTF-8 -> 1007. The test prints a per-section
pass/fail/info/skip table and fails if any non-informational case deviates.

## What's declined, and why

The 36 declines are the §13.3.*/13.5.* cases that offer a reduced
`server_max_window_bits`. The default engine is stdlib `compress/flate`, which
cannot emit a reduced-window stream, so maws conformantly *declines* the offer
and negotiates without it - a clean close, not a failure. Everything else in the
§12/13 permessage-deflate matrix passes.

The 15 informational cases never gate: **7.1.6, 7.13.1, 7.13.2**, plus the
§9.7/§9.8 roundtrip-timing group (performance-only).

§13 offer negotiation is N/A to the client gate: the maws `Dialer` emits a single
fixed offer, so there is no offer matrix to fuzz; its response handling is
covered by `httphead.AcceptDeflateResponse` unit tests.

## Cross-checking with the official `wstest` (optional)

Docker is not required for the gate above. To cross-check against the upstream
suite, run the `examples/echo` server on `:9001` and point the official
container at it:

```bash
go run ./examples/echo   # listens on :9001, the port the fuzzingclient expects

docker run -it --rm --network host \
    -v "${PWD}/internal/conformance/autobahn/config:/config" \
    -v "${PWD}/internal/conformance/autobahn/reports:/reports" \
    crossbario/autobahn-testsuite \
    wstest -m fuzzingclient -s /config/fuzzingclient.json
```

It writes an HTML/JSON report to `reports/server/`; open
`reports/server/index.html`. The config's `"failByDrop": false` matches the
harness: a server that fails a connection by sending its Close frame and then
dropping TCP is conformant.
