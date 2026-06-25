package autobahn

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	ws "github.com/null-enjoyer/maws"
)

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

func echoHandler(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{OriginPatterns: []string{"*"}, Compression: true}
	c, err := u.Upgrade(w, r)
	if err != nil {
		return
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

	nc := c.NetConn()
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, nc)
}
