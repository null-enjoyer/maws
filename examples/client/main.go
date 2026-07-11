// Command client is a maws WebSocket client showing both ways to connect: the
// package-level Dial helper for the common case, and a configured Dialer when
// you need control over subprotocols, compression, or handshake timeouts
//
// It expects an echo server on ws://localhost:9001 (see the echo example)
package main

import (
	"context"
	"log"
	"time"

	"github.com/null-enjoyer/maws"
)

func main() {

	ctx := context.Background()

	// Dial is the one-liner client: connect, run the handshake, return a Conn. The
	// middle return value is the server's *http.Response
	c, _, err := maws.Dial(ctx, "ws://localhost:9001")
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer func() { _ = c.CloseNow() }()

	// WriteMessage/ReadMessage are the whole-message API, versus the streaming
	// NextWriter/NextReader used by the echo server
	if err := c.WriteMessage(maws.Text, []byte("hello from maws.Dial")); err != nil {
		log.Fatalf("write: %v", err)
	}
	_, msg, err := c.ReadMessage()
	if err != nil {
		log.Fatalf("read: %v", err)
	}
	log.Printf("echo: %s", msg)

	// Close sends a Close frame with a status code and reason; CloseNow just drops
	// the socket
	_ = c.Close(maws.StatusNormalClosure, "bye")

	// A Dialer exposes the knobs the Dial helper hides
	d := &maws.Dialer{
		Subprotocols: []string{"chat"}, // offered in Sec-WebSocket-Protocol, most preferred first

		Compression: true, // offer permessage-deflate

		HandshakeTimeout: 10 * time.Second, // bounds the handshake when ctx carries no deadline
	}

	c2, _, err := d.Dial(ctx, "ws://localhost:9001")
	if err != nil {
		log.Fatalf("dial (Dialer): %v", err)
	}
	defer func() { _ = c2.CloseNow() }()

	// Subprotocol reports what the server selected, or "" if it accepted none
	log.Printf("negotiated subprotocol: %q", c2.Subprotocol())

	if err := c2.WriteMessage(maws.Text, []byte("hello from Dialer")); err != nil {
		log.Fatalf("write: %v", err)
	}
	_, msg2, err := c2.ReadMessage()
	if err != nil {
		log.Fatalf("read: %v", err)
	}
	log.Printf("echo: %s", msg2)

	_ = c2.Close(maws.StatusNormalClosure, "done")
}
