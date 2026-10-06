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
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/null-enjoyer/maws"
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
	// NewEngine builds the shard pool (epoll instances plus event-loop goroutines)
	eng, err := maws.NewEngine(echoHandler{}, maws.EngineOptions{
		Upgrader: maws.Upgrader{
			Compression: true,
		},
	})
	if err != nil {
		log.Fatalf("NewEngine: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9002"
	// Engine.Handler returns an http.Handler that upgrades and hands the socket to the engine; the shard loop drives it from then on
	srv := &http.Server{Addr: addr, Handler: eng.Handler()}

	shutdownDone := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			_ = srv.Close()
		}
		_ = eng.Close() // then tear down the engine and its shards
		close(shutdownDone)
	}()

	log.Printf("maws engine echo server listening on %s", addr)
	serveErr := srv.ListenAndServe()
	stop()
	<-shutdownDone
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", serveErr)
	}
	log.Println("server stopped")
}
