package ws_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	ws "github.com/null-enjoyer/maws"
)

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

func ExampleUpgrader() {
	var upgrader ws.Upgrader

	http.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		for {
			typ, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if err := conn.WriteMessage(typ, data); err != nil {
				return
			}
		}
	})

	log.Fatal(http.ListenAndServe(":8080", nil))
}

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
				return
			}
			log.Fatal(err)
		}
		fmt.Printf("received %d bytes\n", len(data))
	}
}

type echoHandler struct{}

func (echoHandler) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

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
