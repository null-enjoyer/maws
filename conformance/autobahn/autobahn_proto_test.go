package autobahn

import "testing"

// TestAutobahnProto runs the SAME §1-13 catalog (517 cases) against the
// parser-backed echo server (server_proto.go), which drives the PUSH-mode
// internal/proto parser over real chunked TCP. It must reach the SAME result as
// the blocking TestAutobahn — 466 pass + 36 conformant declines + 15
// informational, 0 fail — proving the push parser makes the identical protocol
// decisions as the blocking read path under the partial-frame conditions
// (header or payload split across reads) the epoll Engine will face.
//
// Heavy cases (the 8/16 MiB §9 echoes and §9.7/9.8 timing group) are skipped
// under `go test -short`, exactly as TestAutobahn.
func TestAutobahnProto(t *testing.T) {
	srv := newProtoEchoServer()
	defer srv.Close()
	runAutobahnCatalog(t, srv.addr, "Go-native, push parser")
}
