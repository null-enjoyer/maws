// Command engine is a minimal epoll-Engine WebSocket echo server. Where the
// examples/echo server runs the blocking goroutine-per-conn Conn, this one mounts
// the event-driven ws.Engine (epoll on Linux, goroutine-per-conn fallback
// elsewhere): the HTTP handler performs the handshake, hands the connection to a
// shard, and releases the HTTP goroutine. Every complete inbound message is then
// delivered to Handler.Handle on a shared shard loop, and echoed straight back.
package main

import (
	"log"
	"net/http"

	ws "github.com/nickeodash/maws"
)

// echoHandler echoes every complete inbound message. It also implements the
// optional OpenHandler and CloseHandler interfaces to log the connection
// lifecycle, demonstrating how per-connection setup/teardown hooks attach.
//
// IMPORTANT: under the epoll runtime Handle/HandleOpen/HandleClose run INLINE on a
// shared shard event-loop goroutine, so they MUST NOT block — offload slow work to
// a goroutine and write back asynchronously (writes from other goroutines are
// safe). And data is valid ONLY until Handle returns; WriteMessage copies it into
// the framing buffer, so echoing it synchronously is safe and zero-retain.
type echoHandler struct{}

func (echoHandler) HandleOpen(c *ws.Conn) {
	log.Printf("open: %s", c.NetConn().RemoteAddr())
}

func (echoHandler) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	// Echo the message back. Returning a non-nil error tears the connection down.
	return c.WriteMessage(typ, data)
}

func (echoHandler) HandleClose(c *ws.Conn, err error) {
	if code := ws.CloseStatus(err); code != ws.StatusNoClose {
		log.Printf("close: %s peer-close %d", c.NetConn().RemoteAddr(), code)
		return
	}
	log.Printf("close: %s %v", c.NetConn().RemoteAddr(), err)
}

func main() {
	eng, err := ws.NewEngine(echoHandler{}, ws.EngineOptions{
		Upgrader: ws.Upgrader{
			// Allow any origin so a non-browser client (wscat, a load tester) can
			// connect; OriginPatterns is a browser-CSRF control only.
			OriginPatterns: []string{"*"},
			// Negotiate permessage-deflate (RFC 7692) when the client offers it.
			Compression: true,
		},
		// Workers: 0 selects runtime.NumCPU() epoll shards (Linux). The default
		// WriteQueueLimit (4 MiB) tears down a slow consumer rather than buffering
		// without bound.
	})
	if err != nil {
		log.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	addr := ":9002"
	http.Handle("/", eng.Handler())
	log.Printf("maws engine echo server listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}
