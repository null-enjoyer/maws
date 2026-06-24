// Command compression demonstrates permessage-deflate (RFC 7692) on an echo
// server. Setting Upgrader.Compression:true is the only change from a plain
// echo server: maws negotiates deflate with the client automatically, and
// compresses/decompresses every message transparently.
//
// The default engine is stdlib compress/flate — zero extra dependencies.
// To swap in the faster klauspost engine (a separate opt-in module), see the
// commented block below.
//
// Connect with a compression-capable client:
//
//	websocat -t ws://localhost:9005       # websocat negotiates deflate
//	wscat --no-masking ws://localhost:9005 # wscat with compression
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
	// ── optional klauspost engine ─────────────────────────────────────────────
	//
	// The root module is dependency-free: nil FlateFactory = stdlib default.
	// To use the faster github.com/klauspost/compress/flate engine, import the
	// separate submodule and set FlateFactory on the Upgrader:
	//
	//   import "github.com/null-enjoyer/maws/compress/klauspost"
	//
	//   ws.Upgrader{
	//       Compression:  true,
	//       FlateFactory: klauspost.Factory{}, // faster engine, same wire format
	//   }
	//
	// The same Factory works on ws.Dialer and (via the embedded Upgrader) on
	// ws.EngineOptions. nil (the default) = dependency-free stdlib compress/flate.
	// ─────────────────────────────────────────────────────────────────────────
)

func echo(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{
		OriginPatterns: []string{"*"},

		// Enable permessage-deflate negotiation (RFC 7692). The server accepts
		// deflate when the client offers it; clients that do not offer it get a
		// plain uncompressed connection (no error, no change in behavior).
		Compression: true,

		// FlateFactory: nil — use the dependency-free stdlib compress/flate engine.
		// To switch to klauspost (faster): see the import comment above.
	}

	c, err := u.Upgrade(w, r)
	if err != nil {
		// Upgrade already wrote the HTTP error response.
		return
	}
	defer c.CloseNow()

	for {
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
		if err := wtr.Close(); err != nil {
			return
		}
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9005"
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(echo)}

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
