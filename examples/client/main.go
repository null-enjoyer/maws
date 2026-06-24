// Command client demonstrates the maws client (Dialer) connecting to the
// echo server from examples/echo. It shows both the convenience ws.Dial
// entry point and a Dialer configured with subprotocols, compression, and a
// handshake timeout — the headline features that make Dialer worth reaching for
// over the zero-value path.
//
// Run the echo server first:
//
//	go run ./examples/echo
//
// Then, in a second terminal:
//
//	go run ./examples/client
package main

import (
	"context"
	"log"
	"time"

	ws "github.com/null-enjoyer/maws"
)

func main() {
	// ── simple path: package-level Dial ──────────────────────────────────────
	//
	// ws.Dial wraps the zero-value Dialer. The returned *Conn has the same
	// method set as the server-side Conn, except every frame it sends is masked
	// (RFC 6455 §5.3) and it rejects unmasked server frames.

	ctx := context.Background()

	c, _, err := ws.Dial(ctx, "ws://localhost:9001")
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer c.CloseNow()

	if err := c.WriteMessage(ws.Text, []byte("hello from ws.Dial")); err != nil {
		log.Fatalf("write: %v", err)
	}
	_, msg, err := c.ReadMessage()
	if err != nil {
		log.Fatalf("read: %v", err)
	}
	log.Printf("echo: %s", msg)

	// Send a graceful close and wait for the peer's echo close frame.
	_ = c.Close(ws.StatusNormalClosure, "bye")

	// ── full path: Dialer with options ───────────────────────────────────────
	//
	// Use a Dialer when you need subprotocols, compression, a custom TLS
	// config, a proxy NetDial, or extra request headers (Origin, Cookie, …).

	d := &ws.Dialer{
		// Offer the "chat" subprotocol; the echo server negotiates none, but this
		// shows the field. A real server would respond with Sec-WebSocket-Protocol.
		Subprotocols: []string{"chat"},

		// Offer permessage-deflate (RFC 7692); the echo server accepts it because
		// it runs with Upgrader{Compression:true}. Compression is negotiated only
		// when BOTH sides accept it.
		Compression: true,

		// Bound the whole dial + HTTP 101 exchange. A context deadline on the ctx
		// passed to Dial would win; this applies only when the context is open.
		HandshakeTimeout: 10 * time.Second,
	}

	c2, _, err := d.Dial(ctx, "ws://localhost:9001")
	if err != nil {
		log.Fatalf("dial (Dialer): %v", err)
	}
	defer c2.CloseNow()

	log.Printf("negotiated subprotocol: %q", c2.Subprotocol())

	if err := c2.WriteMessage(ws.Text, []byte("hello from Dialer")); err != nil {
		log.Fatalf("write: %v", err)
	}
	_, msg2, err := c2.ReadMessage()
	if err != nil {
		log.Fatalf("read: %v", err)
	}
	log.Printf("echo: %s", msg2)

	_ = c2.Close(ws.StatusNormalClosure, "done")
}
