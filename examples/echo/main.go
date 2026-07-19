// Command echo is a minimal maws WebSocket server. It demonstrates the low-level
// Upgrader API: promote an incoming HTTP request to a WebSocket Conn and echo
// every message back to the sender using the streaming reader/writer API
//
// Run it and point any WebSocket client at ws://localhost:9001
package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/null-enjoyer/maws"
)

func main() {
	// Cancel ctx on SIGINT/SIGTERM for a clean shutdown on Ctrl-C
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9001"
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(echo)}

	// On the signal, stop accepting and give in-flight requests up to 5s to finish
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("maws echo server listening on %s", addr)
	// ListenAndServe returns ErrServerClosed after a graceful Shutdown, not fatal
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}

// echo upgrades a single HTTP request to a WebSocket connection and echoes every
// message back to the peer until the connection closes or errors
func echo(w http.ResponseWriter, r *http.Request) {
	u := &maws.Upgrader{
		OriginPatterns: []string{"*"}, // accept any Origin, tighten for production
		Compression:    true,          // negotiate permessage-deflate when offered
	}
	// Upgrade runs the handshake and hijacks the connection. On failure it has
	// already written an HTTP error response
	c, err := u.Upgrade(w, r)
	if err != nil {
		return
	}
	// CloseNow drops the transport when the handler returns, safe even after a
	// close handshake
	defer func() { _ = c.CloseNow() }()

	// Cap a single inbound message so a hostile peer can't exhaust memory
	c.SetReadLimit(64 << 20)

	for {
		// NextReader streams the message instead of buffering it whole, so large
		// payloads relay with bounded memory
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
