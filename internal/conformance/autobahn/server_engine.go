package autobahn

import (
	"net/http/httptest"
	"strings"

	ws "github.com/null-enjoyer/maws"
)

type engineEchoServer struct {
	srv  *httptest.Server
	eng  *ws.Engine
	addr string
}

type engineEcho struct{}

func (engineEcho) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

func newEngineEchoServer() *engineEchoServer {
	eng, err := ws.NewEngine(engineEcho{}, ws.EngineOptions{
		Upgrader: ws.Upgrader{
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
