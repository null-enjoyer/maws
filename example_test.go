package ws_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	ws "github.com/null-enjoyer/maws"
)

// ExampleDial connects to a server, sends one message, and reads the echo. The
// returned *Conn is a client connection: it masks its writes and rejects masked
// server frames.
func ExampleDial() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, _, err := ws.Dial(ctx, "ws://localhost:8080/echo")
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer conn.CloseNow()

	if err := conn.WriteMessage(ws.Text, []byte("hello")); err != nil {
		log.Fatal(err)
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("server echoed: %s\n", data)
}

// ExampleUpgrader upgrades an HTTP request to a WebSocket connection and runs a
// blocking per-connection echo loop. Each connection is driven from its own
// goroutine (the one net/http hands to the handler).
func ExampleUpgrader() {
	var upgrader ws.Upgrader

	http.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r)
		if err != nil {
			return // Upgrade already wrote the HTTP error response.
		}
		defer conn.CloseNow()

		for {
			typ, data, err := conn.ReadMessage()
			if err != nil {
				return // peer close or a protocol error; the loop ends.
			}
			if err := conn.WriteMessage(typ, data); err != nil {
				return
			}
		}
	})

	log.Fatal(http.ListenAndServe(":8080", nil))
}

// ExampleConn_ReadMessage drains a connection one whole message at a time,
// treating a graceful peer close (status 1000) as a clean end.
func ExampleConn_ReadMessage() {
	conn, _, err := ws.Dial(context.Background(), "ws://localhost:8080/echo")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.CloseNow()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ws.CloseStatus(err) == ws.StatusNormalClosure {
				return // the peer closed gracefully.
			}
			log.Fatal(err)
		}
		fmt.Printf("received %d bytes\n", len(data))
	}
}

// echoHandler echoes every inbound message back to its sender. The Engine invokes
// Handle once per complete message; data must not be retained past the call.
type echoHandler struct{}

func (echoHandler) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

// ExampleNewEngine serves WebSocket connections through the event-driven Engine,
// which uses no goroutine per connection on Linux.
func ExampleNewEngine() {
	engine, err := ws.NewEngine(echoHandler{}, ws.EngineOptions{
		Upgrader: ws.Upgrader{Compression: true},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()

	http.Handle("/ws", engine.Handler())
	log.Fatal(http.ListenAndServe(":8080", nil))
}
