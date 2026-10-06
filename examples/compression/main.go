// Command compression is an echo server demonstrating permessage-deflate
// (RFC 7692). Setting Upgrader.Compression makes maws advertise the extension and
// transparently compress/decompress messages when the client supports it; the
// message-handling code is otherwise identical to an uncompressed server
//
// Run it and connect a compression-capable client to ws://localhost:9005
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

// echo upgrades the request and echoes messages back; with compression negotiated the reader inflates and writer deflates transparently
func echo(conns *graceful.Conns, w http.ResponseWriter, r *http.Request) {
	u := &maws.Upgrader{
		Compression: true, // advertise permessage-deflate in the handshake response
	}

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
	defer func() { _ = c.CloseNow() }()

	for {
		// NextReader yields decompressed plaintext when the inbound message was compressed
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
	// Cancel ctx on SIGINT/SIGTERM for a clean shutdown on Ctrl-C
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9005"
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

	log.Printf("maws compression echo server listening on %s", addr)
	serveErr := srv.ListenAndServe()
	stop()
	<-shutdownDone
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", serveErr)
	}
	log.Println("server stopped")
}
