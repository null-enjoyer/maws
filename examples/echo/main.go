// Command echo is a minimal maws WebSocket server. It demonstrates the low-level
// Upgrader API: promote an incoming HTTP request to a WebSocket Conn and echo
// every message back to the sender using the streaming reader/writer API
//
// Run it and point any WebSocket client at ws://localhost:9001
package main

import (
	"context"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/null-enjoyer/maws"
	"github.com/null-enjoyer/maws/examples/internal/graceful"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", ":9001")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("maws echo server listening on %s", ln.Addr())
	if err := serve(ctx, ln); err != nil {
		log.Fatal(err)
	}
	log.Println("server stopped")
}

func serve(ctx context.Context, ln net.Listener) error {
	conns := graceful.NewConns()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { echo(conns, w, r) })
	return graceful.Serve(ctx, ln, handler, conns)
}

// echo upgrades one HTTP request to a WebSocket and echoes every message until close or error
func echo(conns *graceful.Conns, w http.ResponseWriter, r *http.Request) {
	u := &maws.Upgrader{
		Compression: true, // negotiate permessage-deflate when offered
	}
	// Upgrade runs the handshake and hijacks the connection; on failure it has already written an HTTP error
	c, err := u.Upgrade(w, r)
	if err != nil {
		return
	}
	done, ok := conns.Track(func(deadline time.Time) {
		_ = c.SetWriteDeadline(deadline)
		_ = c.Close(maws.StatusGoingAway, "server shutdown")
	}, func() { _ = c.CloseNow() })
	if !ok {
		_ = c.CloseNow()
		return
	}
	defer done()
	// CloseNow drops the transport when the handler returns, safe even after a close handshake
	defer func() { _ = c.CloseNow() }()

	// Cap a single inbound message so a hostile peer can't exhaust memory
	c.SetReadLimit(64 << 20)

	for {
		// Uncompressed messages stream through reusable buffers. Compression stages whole messages.
		typ, rdr, err := c.NextReader()
		if err != nil {
			return // peer closed, protocol error, or read limit exceeded
		}
		wtr, err := c.NextWriter(typ)
		if err != nil {
			return
		}
		if _, err := io.Copy(wtr, rdr); err != nil {
			return
		}
		// Close flushes the final frame and completes the outgoing message
		if err := wtr.Close(); err != nil {
			return
		}
	}
}
