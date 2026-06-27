// Command engine is a maws echo server built on the event-driven Engine rather
// than a goroutine per connection. The Engine multiplexes many connections over
// epoll (on Linux; it falls back to a goroutine-per-connection model elsewhere)
// and invokes a user Handler as messages arrive, which scales to large numbers
// of mostly-idle connections.
//
// Run it and point any WebSocket client at ws://localhost:9002.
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

// echoHandler echoes each received message back to its sender. It implements
// the required maws.Handler interface plus the optional OpenHandler and
// CloseHandler, which the engine calls when a connection is admitted and torn
// down respectively.
type echoHandler struct{}

// HandleOpen logs each newly admitted connection. It satisfies maws.OpenHandler.
func (echoHandler) HandleOpen(c *maws.Conn) {
	log.Printf("open: %s", c.NetConn().RemoteAddr())
}

// Handle echoes one fully reassembled message back to the peer. data is owned by
// the engine and only valid for this call, but WriteMessage copies what it needs
// before returning, so echoing it directly is safe.
func (echoHandler) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

// HandleClose logs why a connection went away. CloseStatus reports the peer's
// close code when the teardown was a WebSocket close handshake, or StatusNoClose
// for a transport/internal error. It satisfies maws.CloseHandler.
func (echoHandler) HandleClose(c *maws.Conn, err error) {
	if code := maws.CloseStatus(err); code != maws.StatusNoClose {
		log.Printf("close: %s peer-close %d", c.NetConn().RemoteAddr(), code)
		return
	}
	log.Printf("close: %s %v", c.NetConn().RemoteAddr(), err)
}

func main() {
	// NewEngine builds the shard pool (epoll instances plus event-loop
	// goroutines). The embedded Upgrader supplies the handshake settings shared
	// by every connection the engine accepts.
	eng, err := maws.NewEngine(echoHandler{}, maws.EngineOptions{
		Upgrader: maws.Upgrader{
			OriginPatterns: []string{"*"},
			Compression:    true,
		},
	})
	if err != nil {
		log.Fatalf("NewEngine: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9002"
	// Engine.Handler returns an http.Handler that performs the upgrade and hands
	// the socket to the engine; the HTTP goroutine returns right after the
	// handshake, and the shard loop drives the connection from then on.
	srv := &http.Server{Addr: addr, Handler: eng.Handler()}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx) // stop accepting new HTTP connections first
		_ = eng.Close()           // then tear down the engine and its shards
	}()

	log.Printf("maws engine echo server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}
