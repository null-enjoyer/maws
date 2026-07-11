package autobahn

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/null-enjoyer/maws"
)

// echoServer is an in-process httptest server running the streaming echo loop
// over the high-level maws.Conn API (mirrors examples/echo)
type echoServer struct {
	srv  *httptest.Server
	addr string
}

func newEchoServer() *echoServer {
	srv := httptest.NewServer(http.HandlerFunc(echoHandler))
	addr := strings.TrimPrefix(srv.URL, "http://")
	return &echoServer{srv: srv, addr: addr}
}

func (e *echoServer) Close() { e.srv.Close() }

// echoHandler upgrades the request and streams every message back via
// NextReader/NextWriter until the peer closes or errors
func echoHandler(w http.ResponseWriter, r *http.Request) {
	u := &maws.Upgrader{OriginPatterns: []string{"*"}, Compression: true}
	c, err := u.Upgrade(w, r)
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	c.SetReadLimit(64 << 20)

	for {
		typ, rdr, err := c.NextReader()
		if err != nil {
			break
		}
		wtr, err := c.NextWriter(typ)
		if err != nil {
			break
		}
		if _, err := io.Copy(wtr, rdr); err != nil {
			break
		}
		if err := wtr.Close(); err != nil {
			break
		}
	}

	// Drain bytes still in flight (e.g. the peer's Close echo) so teardown is
	// graceful rather than an RST mid-handshake
	nc := c.NetConn()
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, nc)
}
