// Command chat is a tiny broadcast server built on the epoll Engine. Every
// message a client sends is echoed to ALL connected clients (including the
// sender), demonstrating:
//
//   - OpenHandler / CloseHandler for per-connection lifecycle hooks,
//   - concurrent cross-goroutine writes (safe with maws: writes are
//     serialized internally per connection),
//   - the BLOCKING CONTRACT: Handle runs inline on the shared shard loop
//     goroutine and MUST NOT block, so fan-out writes go to separate
//     goroutines and the message payload is copied before they start.
//
// Connect with websocat, wscat, or the examples/client:
//
//	websocat ws://localhost:9003
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	ws "github.com/null-enjoyer/maws"
)

// chatRoom tracks every open connection and broadcasts inbound messages.
type chatRoom struct {
	mu    sync.Mutex
	conns map[*ws.Conn]struct{}
}

// HandleOpen is called once, after the handshake succeeds, on the shard loop
// goroutine. It MUST NOT block.
func (r *chatRoom) HandleOpen(c *ws.Conn) {
	r.mu.Lock()
	r.conns[c] = struct{}{}
	r.mu.Unlock()
	log.Printf("[+] %s  (total: %d)", c.NetConn().RemoteAddr(), r.count())
}

// Handle is called for each complete inbound message on the shard loop
// goroutine. It MUST NOT block. The data slice is only valid until Handle
// returns, so we copy it before handing it off to goroutines.
func (r *chatRoom) Handle(c *ws.Conn, typ ws.MessageType, data []byte) error {
	// Copy payload — data aliases a shard-internal buffer reused on the next
	// event; the goroutines below would race on it without a copy.
	msg := make([]byte, len(data))
	copy(msg, data)

	r.mu.Lock()
	peers := make([]*ws.Conn, 0, len(r.conns))
	for conn := range r.conns {
		peers = append(peers, conn)
	}
	r.mu.Unlock()

	// Fan out: one goroutine per peer. Writes from other goroutines are safe
	// (maws serialises them internally); a write error just tears that
	// individual connection down through the normal close path.
	for _, peer := range peers {
		go func(p *ws.Conn) {
			_ = p.WriteMessage(typ, msg)
		}(peer)
	}
	return nil
}

// HandleClose is called once per connection as it tears down, on the shard
// loop goroutine. It MUST NOT block.
func (r *chatRoom) HandleClose(c *ws.Conn, err error) {
	r.mu.Lock()
	delete(r.conns, c)
	r.mu.Unlock()

	if code := ws.CloseStatus(err); code != ws.StatusNoClose {
		log.Printf("[-] %s  close %d  (total: %d)", c.NetConn().RemoteAddr(), code, r.count())
		return
	}
	log.Printf("[-] %s  %v  (total: %d)", c.NetConn().RemoteAddr(), err, r.count())
}

func (r *chatRoom) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func main() {
	room := &chatRoom{conns: make(map[*ws.Conn]struct{})}

	eng, err := ws.NewEngine(room, ws.EngineOptions{
		Upgrader: ws.Upgrader{
			OriginPatterns: []string{"*"},
			Compression:    true,
		},
	})
	if err != nil {
		log.Fatalf("NewEngine: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9003"
	srv := &http.Server{Addr: addr, Handler: eng.Handler()}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		_ = eng.Close()
	}()

	log.Printf("maws chat server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}
