//go:build linux

package autobahn

import (
	"net"
	"testing"

	"github.com/null-enjoyer/maws"
)

func TestAutobahnEngineServe(t *testing.T) {
	testEngineListenerCatalog(t, "epoll Engine direct listener", func(e *maws.Engine, ln *net.TCPListener) error {
		return e.Serve(ln)
	})
}

func TestAutobahnEngineServeNative(t *testing.T) {
	testEngineListenerCatalog(t, "epoll Engine native accept4 listener", (*maws.Engine).ServeNative)
}

func testEngineListenerCatalog(t *testing.T, label string, serve func(*maws.Engine, *net.TCPListener) error) {
	t.Helper()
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
	go func() { done <- serve(e, ln.(*net.TCPListener)) }()
	runAutobahnCatalog(t, ln.Addr().String(), label)
	_ = e.Close()
	<-done
}
