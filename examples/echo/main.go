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
	"github.com/null-enjoyer/maws/examples/internal/graceful"
)

func main() {
	// Cancel ctx on SIGINT/SIGTERM for a clean shutdown on Ctrl-C
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9001"
	conns := graceful.NewConns()
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		echo(conns, w, r)
	})}

	shutdownDone := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conns.StopAdmission()
		if err := srv.Shutdown(shutCtx); err != nil {
			_ = srv.Close()
		}
		conns.Shutdown(shutCtx)
		close(shutdownDone)
	}()

	log.Printf("maws echo server listening on %s", addr)
	// ListenAndServe returns ErrServerClosed after a graceful Shutdown, not fatal
	serveErr := srv.ListenAndServe()
	stop()
	<-shutdownDone
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", serveErr)
	}
	log.Println("server stopped")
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
		// NextReader streams the message instead of buffering it whole, so large payloads relay with bounded memory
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
