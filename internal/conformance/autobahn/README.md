# Autobahn conformance — maws server & client

This directory holds two independent ways to run the Autobahn Testsuite
`fuzzingclient` (server role) against the maws echo server, plus the
byte-exact case catalog (`CASES.md`) both are checked against.

It also runs the **client-direction gate** (`TestAutobahnClient`): the same
catalog inverted (§1–10 + §12 = 391 cases) is driven by a raw RFC 6455
*fuzzingserver* peer (`acceptPeer`) against the maws `Dialer`, which echoes as
the system under test. §13 (permessage-deflate offer negotiation) is excluded —
the client emits a single fixed offer, so there is no offer matrix to fuzz; its
response handling is covered by `httphead.AcceptDeflateResponse` unit tests. The
inverted gate reuses the catalog because every case closure speaks role-agnostic
frame primitives; only the mask bit (`maskSends`) and the handshake direction
differ.

1. **`go test ./internal/conformance/autobahn/`** — a stdlib-only, Go-native
   reproduction of the fuzzingclient that runs entirely in-process (no Docker).
   This is the gate that runs in CI and is described first below.
2. **The official `crossbario/autobahn-testsuite` Docker image** — the
   authoritative `wstest -m fuzzingclient` run, for when Docker is available.
   Config in [`config/fuzzingclient.json`](config/fuzzingclient.json).

Both drive the same `examples/echo` server semantics and reproduce the same
verdict for sections 1–10 (the no-compression gate: **301 cases**).

---

## 1. Go-native test (no Docker)

```bash
# Full run — all 301 cases of §1–10, including the 8/16 MiB §9 echoes and the
# §9.7/9.8 timing group.
go test -v -run TestAutobahn ./internal/conformance/autobahn/

# Fast run — skips the heavy (8/16 MiB and 1000×-message timing) cases.
go test -short -run TestAutobahn ./internal/conformance/autobahn/
```

It starts an in-process `httptest.Server` whose handler upgrades with
`maws.Upgrader{OriginPatterns: ["*"]}` and runs the reference streaming echo loop
(`NextReader` → `NextWriter` via `io.Copy`, then `wtr.Close`) with
`SetReadLimit(64<<20)` — i.e. exactly `examples/echo`. A raw RFC 6455 client
(no use of `internal/frame` for sending, so it can emit malformed frames)
connects per case and asserts the server's exact close behaviour from `CASES.md`:
echo-OK + clean 1000, protocol error → 1002, invalid UTF-8 → 1007, with the
three informational cases (7.1.6, 7.13.1, 7.13.2) and the 9.7/9.8 timing group
always passing. The test prints a per-section pass/fail/info/skip table and
fails if any non-informational case deviates.

---

## 2. Official Docker harness (`wstest`)

Docker is **not** required for the gate above; this is for cross-checking with
the upstream suite when Docker is available.

### a. Start the echo server on :9001

```bash
go run ./examples/echo      # listens on :9001 — the port the fuzzingclient expects
```

`examples/echo/main.go` is the `:9001` echo server: it upgrades every request
and streams each message back unchanged.

### b. Point the config at the host the server is reachable on

The Docker container cannot reach the server over the WSL loopback, so the
config uses the WSL `eth0` address. Replace the `WSL_ETH0_IP` placeholder in
[`config/fuzzingclient.json`](config/fuzzingclient.json) with the address from:

```bash
ip -4 addr show eth0 | awk '/inet /{print $2}' | cut -d/ -f1
```

(Or, if you run the echo server inside the same Docker network, use that host
name / `host.docker.internal`.)

### c. Run the fuzzingclient

```bash
docker run -it --rm \
    -v "${PWD}/internal/conformance/autobahn/config:/config" \
    -v "${PWD}/internal/conformance/autobahn/reports:/reports" \
    crossbario/autobahn-testsuite \
    wstest -m fuzzingclient -s /config/fuzzingclient.json
```

This runs cases `1.*`–`10.*` (matching the Go-native gate; §8 has no cases, and
§11–13 are the permessage-deflate gate, not covered by this runner) and writes the
HTML/JSON report to `internal/conformance/autobahn/reports/server/` (`/reports/server`
inside the container, per the config's `outdir`). Open
`reports/server/index.html` to inspect per-case results.

`"options": {"failByDrop": false}` matches `CASES.md`: a server that fails a
connection by sending its Close frame and then dropping TCP is conformant.
