//go:build linux

package autobahn

import "testing"

func TestAutobahnEngine(t *testing.T) {
	srv := newEngineEchoServer()
	defer srv.Close()
	runAutobahnCatalog(t, srv.addr, "epoll Engine")
}
