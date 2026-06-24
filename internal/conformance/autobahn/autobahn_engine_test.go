package autobahn

import "testing"

// TestAutobahnEngine runs the SAME §1-13 catalog (517 cases) against the
// event-driven ws.Engine echo server (server_engine.go). On Linux this drives
// the multi-shard epoll event loop (read until EAGAIN -> push parser -> inline
// dispatch -> write queue with the EPOLLOUT toggle) over real chunked TCP; off
// Linux it drives the goroutine-per-conn fallback. It must reach the SAME result
// as the blocking TestAutobahn and the push-parser TestAutobahnProto — 466 pass +
// 36 conformant declines + 15 informational, 0 fail — proving the Engine serves
// the full suite without a goroutine per connection and without regressing any
// protocol decision under connection churn and partial-frame conditions.
//
// Heavy cases (the 8/16 MiB §9 echoes and §9.7/9.8 timing group) are skipped
// under `go test -short`, exactly as TestAutobahn.
func TestAutobahnEngine(t *testing.T) {
	srv := newEngineEchoServer()
	defer srv.Close()
	runAutobahnCatalog(t, srv.addr, "epoll Engine")
}
