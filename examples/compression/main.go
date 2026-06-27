// Command compression is an echo server that demonstrates permessage-deflate
// (RFC 7692). Setting Upgrader.Compression makes maws advertise the extension
// during the handshake and transparently compress outbound and decompress
// inbound messages whenever the client also supports it; the message-handling
// code is otherwise identical to an uncompressed server.
//
// Run it and connect a compression-capable client to ws://localhost:9005.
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

// echo upgrades the request and echoes messages back. With compression
// negotiated the reader transparently inflates inbound payloads and the writer
// deflates outbound ones, so the loop itself is unaware that any compression is
// happening.
func echo(w http.ResponseWriter, r *http.Request) {
	u := &maws.Upgrader{
		OriginPatterns: []string{"*"},

		Compression: true, // advertise permessage-deflate in the handshake response
	}

	c, err := u.Upgrade(w, r)
	if err != nil {
		return
	}
	defer c.CloseNow()

	for {
		// NextReader yields decompressed plaintext when the inbound message was
		// compressed; the message type tells text from binary.
		typ, rdr, err := c.NextReader()
		if err != nil {
			return
		}
		wtr, err := c.NextWriter(typ)
		if err != nil {
			return
		}
		if _, err := io.Copy(wtr, rdr); err != nil {
			return
		}
		// Close compresses (when negotiated) and flushes the final frame.
		if err := wtr.Close(); err != nil {
			return
		}
	}
}

func main() {
	// Cancel ctx on SIGINT/SIGTERM so the server shuts down cleanly on Ctrl-C.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9005"
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(echo)}

	// Drain in-flight requests for up to 5s once the signal arrives.
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("maws compression echo server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}
