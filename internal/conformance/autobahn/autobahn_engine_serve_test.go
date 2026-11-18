//go:build linux

package autobahn

import (
	"net"
	"testing"

	"github.com/null-enjoyer/maws"
)

func TestAutobahnEngineServe(t *testing.T) {
	e, err := maws.NewEngine(engineEcho{}, maws.EngineOptions{Upgrader: maws.Upgrader{OriginPatterns: []string{"*"}, Compression: true, MaxMessageSize: 64 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Serve(ln) }()
	runAutobahnCatalog(t, ln.Addr().String(), "epoll Engine direct listener")
	_ = e.Close()
	<-done
}
