package autobahn

import (
	"net/http/httptest"
	"strings"

	ws "github.com/null-enjoyer/maws"
)

// This file adds a THIRD in-process echo server that drives the event-driven
// ws.Engine (epoll on Linux, goroutine-per-conn fallback elsewhere). It runs the
// SAME Autobahn catalog as the blocking and push-parser servers, exercising the
// engine's read/write/parse/dispatch path end-to-end over real (chunked) TCP —
// including the harness's chopsize partial-frame cases and the churn of 517
// short-lived connections.

// engineEchoServer is the Engine-backed counterpart of echoServer.
type engineEchoServer struct {
	srv  *httptest.Server
	eng  *ws.Engine
	addr string
}

// engineEcho is the Engine Handler: it echoes every complete inbound message
// straight back. data is valid only for the duration of Handle, and WriteMessage
// copies it into the framing buffer, so the zero-copy aliasing contract holds.
type engineEcho struct{}

func (engineEcho) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

// newEngineEchoServer starts the in-process Engine-backed echo server. It mirrors
// the blocking echo server's policy: any origin, permessage-deflate negotiated,
// and a 64 MiB message limit (the parser's ReadLimit, via MaxMessageSize).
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

// Close shuts the HTTP server down (stops accepting) and then the Engine (tears
// down any live connections and stops the shard loops).
func (e *engineEchoServer) Close() {
	e.srv.Close()
	_ = e.eng.Close()
}
