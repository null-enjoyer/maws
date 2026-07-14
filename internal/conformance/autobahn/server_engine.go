//go:build linux

package autobahn

import (
	"net/http/httptest"
	"strings"

	"github.com/null-enjoyer/maws"
)

// engineEchoServer runs the echo over the callback-driven maws.Engine instead of
// the blocking Conn loop
type engineEchoServer struct {
	srv  *httptest.Server
	eng  *maws.Engine
	addr string
}

type engineEcho struct{}

func (engineEcho) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

func newEngineEchoServer() *engineEchoServer {
	eng, err := maws.NewEngine(engineEcho{}, maws.EngineOptions{
		Upgrader: maws.Upgrader{
			OriginPatterns: []string{"*"},
			Compression:    true,
			MaxMessageSize: 64 << 20,
		},
	})
	if err != nil {
		panic("autobahn: NewEngine: " + err.Error())
	}
	srv := httptest.NewServer(eng.Handler())
	addr := strings.TrimPrefix(srv.URL, "http://")
	return &engineEchoServer{srv: srv, eng: eng, addr: addr}
}

func (e *engineEchoServer) Close() {
	e.srv.Close()
	_ = e.eng.Close()
}
