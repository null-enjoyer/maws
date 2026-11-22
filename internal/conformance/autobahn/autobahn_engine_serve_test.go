//go:build linux

package autobahn

import (
	"net"
	"testing"

	"github.com/null-enjoyer/maws"
)

// wrappedListener hides the *net.TCPListener type, so Serve uses ln.Accept
// with the goroutine handshake
type wrappedListener struct{ *net.TCPListener }

func TestAutobahnEngineServe(t *testing.T) {
	testAutobahnEngineServe(t, false, "epoll Engine direct listener")
}

func TestAutobahnEngineServeWrapped(t *testing.T) {
	testAutobahnEngineServe(t, true, "epoll Engine wrapped listener")
}

func testAutobahnEngineServe(t *testing.T, wrap bool, title string) {
	e, err := maws.NewEngine(engineEcho{}, maws.EngineOptions{Upgrader: maws.Upgrader{OriginPatterns: []string{"*"}, Compression: true, MaxMessageSize: 64 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	var l net.Listener = ln
	if wrap {
		l = wrappedListener{ln}
	}
	done := make(chan error, 1)
	go func() { done <- e.Serve(l) }()
	runAutobahnCatalog(t, ln.Addr().String(), title)
	_ = e.Close()
	<-done
}
