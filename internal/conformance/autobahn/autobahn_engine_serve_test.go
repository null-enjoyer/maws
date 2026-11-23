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
	testAutobahnEngineServe(t, false, 0, "epoll Engine direct listener")
}

func TestAutobahnEngineServeWrapped(t *testing.T) {
	testAutobahnEngineServe(t, true, 0, "epoll Engine wrapped listener")
}

// TestAutobahnEngineServeSpin covers the opt-in spin loop with loop-side handshakes
func TestAutobahnEngineServeSpin(t *testing.T) {
	testAutobahnEngineServe(t, false, 128, "epoll Engine direct listener, spin 128")
}

func testAutobahnEngineServe(t *testing.T, wrap bool, spin int, title string) {
	e, err := maws.NewEngine(engineEcho{}, maws.EngineOptions{
		Upgrader:   maws.Upgrader{OriginPatterns: []string{"*"}, Compression: true, MaxMessageSize: 64 << 20},
		SpinBudget: spin,
	})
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
