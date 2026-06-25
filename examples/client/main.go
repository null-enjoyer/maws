package main

import (
	"context"
	"log"
	"time"

	"github.com/null-enjoyer/maws"
)

func main() {

	ctx := context.Background()

	c, _, err := maws.Dial(ctx, "ws://localhost:9001")
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer c.CloseNow()

	if err := c.WriteMessage(maws.Text, []byte("hello from maws.Dial")); err != nil {
		log.Fatalf("write: %v", err)
	}
	_, msg, err := c.ReadMessage()
	if err != nil {
		log.Fatalf("read: %v", err)
	}
	log.Printf("echo: %s", msg)

	_ = c.Close(maws.StatusNormalClosure, "bye")

	d := &maws.Dialer{
		Subprotocols: []string{"chat"},

		Compression: true,

		HandshakeTimeout: 10 * time.Second,
	}

	c2, _, err := d.Dial(ctx, "ws://localhost:9001")
	if err != nil {
		log.Fatalf("dial (Dialer): %v", err)
	}
	defer c2.CloseNow()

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
