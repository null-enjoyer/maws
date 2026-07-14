//go:build linux

package maws_test

import (
	"log"
	"net/http"

	"github.com/null-enjoyer/maws"
)

type echoHandler struct{}

func (echoHandler) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	return c.WriteMessage(typ, data)
}

func ExampleNewEngine() {
	engine, err := maws.NewEngine(echoHandler{}, maws.EngineOptions{
		Upgrader: maws.Upgrader{Compression: true},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()

	http.Handle("/ws", engine.Handler())
	log.Fatal(http.ListenAndServe(":8080", nil))
}
