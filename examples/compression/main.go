// Command compression is an echo server demonstrating permessage-deflate
// (RFC 7692). Setting Upgrader.Compression makes maws advertise the extension and
// transparently compress/decompress messages when the client supports it; the
// message-handling code is otherwise identical to an uncompressed server
//
// Run it and connect a compression-capable client to ws://localhost:9005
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", ":9005")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("maws compression server listening on %s", ln.Addr())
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
