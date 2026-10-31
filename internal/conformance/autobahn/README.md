# Autobahn conformance - maws server & client

maws is verified against an in-tree, stdlib-only reproduction of the
[Autobahn Testsuite](https://github.com/crossbario/autobahn-testsuite). It runs
entirely in-process (no Docker) and is the gate that runs in CI.

## Verdict

**Server gate** - the `fuzzingclient` catalog (§1-13, 517 cases) driven
against the `examples/echo` server, run three times, once per runtime (blocking
`Conn`, push-mode parser, and epoll `Engine`):

> **466 OK + 36 conformant declines + 15 informational, 0 fail**

**Client gate** (`TestAutobahnClient`) - the same catalog inverted (§1-10 + §12
= 391 cases), driven by a raw RFC 6455 *fuzzingserver* peer against the maws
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

The 15 informational cases never gate: 7.1.6, 7.13.1, 7.13.2, plus the
§9.7/§9.8 roundtrip-timing group (performance-only).

§13 offer negotiation is N/A to the client gate: the maws `Dialer` emits a single
fixed offer, so there is no offer matrix to fuzz; its response handling is
covered by `httphead.AcceptDeflateResponse` unit tests.

## Cross-checking with the official `wstest`

The independent upstream suite runs against both runnable server examples. On Linux with Go,
Docker and Python 3, leave ports 9001 and 9002 free and run:

```bash
python3 internal/conformance/autobahn/run_official.py /tmp/maws-autobahn-report
```

The destination must not exist. The wrapper builds and starts the blocking and Engine servers,
runs the pinned official image, validates the JSON verdicts and stops both servers. It records
server logs, `wstest.log`, the effective config, and HTML/JSON reports under `server/`.
Docker exit state is saved in `container-state.json` before cleanup, including its exit code
and OOM flag, so a killed test container can be distinguished from protocol verdict failures.
A container exit code of zero alone is not a pass: missing cases, unexpected declines and failed
close verdicts make the wrapper fail. Existing reports can be checked again:

```bash
python3 internal/conformance/autobahn/run_official.py --check /tmp/maws-autobahn-report
```

The image is `crossbario/autobahn-testsuite:25.10.1`, pinned by SHA-256 in the wrapper.
It runs on Linux/amd64; other architectures require Docker platform emulation.
Each server runs all 517 configured cases. The expected upstream result is 478 OK,
36 UNIMPLEMENTED reduced-window negotiation declines and 3 INFORMATIONAL, with no failures.
The upstream suite counts twelve timing cases as OK that the native gate classifies as
informational; this accounts for the different totals. The 36 permitted declines remain
limited to sections 13.3 and 13.5. Close verdicts are checked separately.

Independent Gorilla and coder clients also exercise blocking ws/wss and Linux Engine ws:

```bash
cd bench
go test -race ./internal/interop
```

These checks cover compressed and uncompressed fragmented input, text/binary integrity,
ping/pong, normal close and rejection at the decoded-message size limit. The root module
remains dependency-free; the external clients use the existing benchmark module's dependencies.
