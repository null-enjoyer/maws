// Command chat is a broadcast chat server built on the maws Engine: every message
// from any client is relayed to all connected clients. It demonstrates how to
// keep shared state (the set of live connections) across Engine callbacks, which
// may run concurrently on different shard goroutines.
//
// Run it and connect several WebSocket clients to ws://localhost:9003.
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

	"github.com/null-enjoyer/maws"
)

// chatRoom holds the set of currently connected clients. The Engine may invoke
// the handler methods from multiple shard goroutines at once, so all access to
// conns is guarded by mu. chatRoom implements maws.Handler, OpenHandler, and
// CloseHandler.
type chatRoom struct {
	mu    sync.Mutex               // guards conns
	conns map[*maws.Conn]struct{} // set of live connections
}

// HandleOpen registers a newly connected client and logs the current total.
func (r *chatRoom) HandleOpen(c *maws.Conn) {
	r.mu.Lock()
	r.conns[c] = struct{}{}
	r.mu.Unlock()
	log.Printf("[+] %s  (total: %d)", c.NetConn().RemoteAddr(), r.count())
}

// Handle broadcasts an incoming message to every connected client.
func (r *chatRoom) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	// data is owned by the engine and only valid during this call, so copy it
	// before handing it to goroutines that outlive the callback.
	msg := make([]byte, len(data))
	copy(msg, data)

	// Snapshot the peer set under the lock, then release it before writing so a
	// slow client cannot block the room while holding the mutex.
	r.mu.Lock()
	peers := make([]*maws.Conn, 0, len(r.conns))
	for conn := range r.conns {
		peers = append(peers, conn)
	}
	r.mu.Unlock()

	// Fan out concurrently; each Conn serializes its own writes internally, so
	// writing to distinct peers from separate goroutines is safe.
	for _, peer := range peers {
		go func(p *maws.Conn) {
			_ = p.WriteMessage(typ, msg)
		}(peer)
	}
	return nil
}

// HandleClose removes a disconnected client and logs why it left.
func (r *chatRoom) HandleClose(c *maws.Conn, err error) {
	r.mu.Lock()
	delete(r.conns, c)
	r.mu.Unlock()

	// A peer-initiated close carries a status code; anything else is a transport
	// or internal error.
	if code := maws.CloseStatus(err); code != maws.StatusNoClose {
		log.Printf("[-] %s  close %d  (total: %d)", c.NetConn().RemoteAddr(), code, r.count())
		return
	}
	log.Printf("[-] %s  %v  (total: %d)", c.NetConn().RemoteAddr(), err, r.count())
}

// count returns the number of currently connected clients.
func (r *chatRoom) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func main() {
	// The map must be initialized before the engine starts delivering callbacks.
	room := &chatRoom{conns: make(map[*maws.Conn]struct{})}

	// One engine instance fans every connection's messages into the shared room.
	eng, err := maws.NewEngine(room, maws.EngineOptions{
		Upgrader: maws.Upgrader{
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
		_ = srv.Shutdown(shutCtx) // stop accepting new HTTP connections first
		_ = eng.Close()           // then tear down the engine and its shards
	}()

	log.Printf("maws chat server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}
