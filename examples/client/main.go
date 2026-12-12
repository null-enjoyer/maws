// Command client is a maws WebSocket client showing both ways to connect: the
// package-level Dial helper for the common case, and a configured Dialer when
// you need control over subprotocols, compression, or handshake timeouts
//
// It expects an echo server on ws://localhost:9001 (see the echo example)
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/null-enjoyer/maws"
)

func main() {
	if err := run(context.Background(), "ws://localhost:9001"); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, url string) error {
	// Dial is the one-liner client: connect, handshake, return a Conn; the middle return is the server's *http.Response
	c, resp, err := maws.Dial(ctx, url)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	defer func() { _ = c.CloseNow() }()

	// WriteMessage/ReadMessage are the whole-message API, versus the streaming NextWriter/NextReader
	if err := c.WriteMessage(maws.Text, []byte("hello from maws.Dial")); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	_, msg, err := c.ReadMessage()
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	log.Printf("echo: %s", msg)

	// Close sends a Close frame with a status code and reason; CloseNow just drops the socket
	_ = c.Close(maws.StatusNormalClosure, "bye")

	// A Dialer exposes the knobs the Dial helper hides
	d := &maws.Dialer{
		Subprotocols: []string{"chat"}, // offered in Sec-WebSocket-Protocol, most preferred first

		Compression: true, // offer permessage-deflate

		HandshakeTimeout: 10 * time.Second, // bounds the handshake when ctx carries no deadline
	}

	c2, resp2, err := d.Dial(ctx, url)
	if err != nil {
		return fmt.Errorf("dial (Dialer): %w", err)
	}
	defer func() { _ = resp2.Body.Close() }()
	defer func() { _ = c2.CloseNow() }()

	// Subprotocol reports what the server selected, or "" if it accepted none
	log.Printf("negotiated subprotocol: %q", c2.Subprotocol())

	if err := c2.WriteMessage(maws.Text, []byte("hello from Dialer")); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	_, msg2, err := c2.ReadMessage()
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	log.Printf("echo: %s", msg2)

	return c2.Close(maws.StatusNormalClosure, "done")
}
