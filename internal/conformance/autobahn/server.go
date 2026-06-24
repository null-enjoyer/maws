package autobahn

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	ws "github.com/null-enjoyer/maws"
)

// echoServer is the in-process server under test: an httptest.Server whose
// handler upgrades with ws.Upgrader and runs the reference streaming echo loop.
type echoServer struct {
	srv  *httptest.Server
	addr string // host:port the raw client dials
}

// newEchoServer starts the in-process echo server. The handler mirrors
// examples/echo: NextReader -> NextWriter via io.Copy, then wtr.Close, with a
// 64 MiB read limit and OriginPatterns ["*"].
func newEchoServer() *echoServer {
	srv := httptest.NewServer(http.HandlerFunc(echoHandler))
	addr := strings.TrimPrefix(srv.URL, "http://")
	return &echoServer{srv: srv, addr: addr}
}

// Close shuts the server down.
func (e *echoServer) Close() { e.srv.Close() }

// echoHandler upgrades the request and runs the per-connection echo loop. After
// the loop ends (peer close or protocol failure) it drains any bytes still
// queued from the client before closing the socket: the library has already
// written its Close frame to the transport, and draining converts what would
// otherwise be a close-with-unread-data RST (which can discard that in-flight
// Close frame on the client) into a clean FIN, so the harness reliably observes
// the close code the library sent. This is a transport-teardown nicety only; it
// does not change any WebSocket behaviour under test.
func echoHandler(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{OriginPatterns: []string{"*"}, Compression: true}
	c, err := u.Upgrade(w, r)
	if err != nil {
		return // Upgrade already wrote the HTTP error response.
	}
	defer c.CloseNow()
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

	// Drain queued client bytes so the close is delivered over a clean FIN
	// rather than racing an RST. Returns as soon as the client closes its side.
	nc := c.NetConn()
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, nc)
}
