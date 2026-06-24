// Command echo is a minimal WebSocket echo server used by the Autobahn
// conformance harness. It upgrades every request and echoes each message back
// by streaming it from a NextReader straight into a NextWriter with io.Copy, so
// even multi-megabyte messages are never buffered whole.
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

	ws "github.com/null-enjoyer/maws"
)

func main() {
	// Shut down cleanly on Ctrl-C or SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9001" // the port the Autobahn fuzzingclient expects
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(echo)}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("maws echo server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}

// echo upgrades the request and runs the per-connection echo loop.
func echo(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{
		// Allow any origin: the conformance driver connects without a browser
		// same-origin guarantee.
		OriginPatterns: []string{"*"},
		// Negotiate permessage-deflate (RFC 7692) so the Autobahn §12/§13 cases
		// exercise the compression path; uncompressed clients are unaffected.
		Compression: true,
	}
	c, err := u.Upgrade(w, r)
	if err != nil {
		// Upgrade already wrote the HTTP error response.
		return
	}
	defer c.CloseNow()

	// 64 MiB is comfortably above the largest Autobahn payload while still
	// bounding memory against a hostile length.
	c.SetReadLimit(64 << 20)

	for {
		typ, rdr, err := c.NextReader()
		if err != nil {
			// A clean close from the peer (CloseStatus(err) != -1) or any read
			// failure ends the loop; the deferred CloseNow releases the socket.
			return
		}
		wtr, err := c.NextWriter(typ)
		if err != nil {
			return
		}
		// Stream the message through without materializing it.
		if _, err := io.Copy(wtr, rdr); err != nil {
			return
		}
		if err := wtr.Close(); err != nil {
			return
		}
	}
}
