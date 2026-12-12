//go:build linux

// Command engine is a maws echo server built on the event-driven Engine rather
// than a goroutine per connection. The Engine multiplexes many connections over
// epoll and invokes a user Handler as messages arrive, scaling to large numbers
// of mostly-idle connections. The Engine is Linux-only
//
// Run it and point any WebSocket client at ws://localhost:9002
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/null-enjoyer/maws"
	"github.com/null-enjoyer/maws/examples/internal/graceful"
)

// echoHandler echoes each received message back to its sender
type echoHandler struct{}

// HandleOpen logs each newly admitted connection (satisfies maws.OpenHandler)
func (echoHandler) HandleOpen(c *maws.Conn) {
	log.Printf("open: %s", c.NetConn().RemoteAddr())
}

// Handle echoes one reassembled message back to the peer; data is engine-owned for this call, but WriteMessage copies before returning
func (echoHandler) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

// HandleClose logs why a connection went away (satisfies maws.CloseHandler)
func (echoHandler) HandleClose(c *maws.Conn, err error) {
	if code := maws.CloseStatus(err); code != maws.StatusNoClose {
		log.Printf("close: %s peer-close %d", c.NetConn().RemoteAddr(), code)
		return
	}
	log.Printf("close: %s %v", c.NetConn().RemoteAddr(), err)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", ":9002")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("maws engine server listening on %s", ln.Addr())
	if err := serve(ctx, ln); err != nil {
		log.Fatal(err)
	}
	log.Println("server stopped")
}

func serve(ctx context.Context, ln net.Listener) error {
	eng, err := maws.NewEngine(echoHandler{}, maws.EngineOptions{Upgrader: maws.Upgrader{Compression: true}})
	if err != nil {
		_ = ln.Close()
		return err
	}
	serveErr := graceful.Serve(ctx, ln, eng.Handler(), nil)
	return errors.Join(serveErr, eng.Close())
}
