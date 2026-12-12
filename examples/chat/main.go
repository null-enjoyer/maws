//go:build linux

// Command chat is a broadcast chat server built on the maws Engine: every message
// from any client is relayed to all connected clients. It shows how to keep shared
// state across Engine callbacks, which may run concurrently on different shards.
// The Engine is Linux-only
//
// Run it and connect several WebSocket clients to ws://localhost:9003
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/null-enjoyer/maws"
	"github.com/null-enjoyer/maws/examples/internal/graceful"
)

// chatRoom holds the connected clients, guarded by mu since the Engine may invoke handlers from multiple shard goroutines at once
type chatRoom struct {
	mu    sync.Mutex              // guards conns
	conns map[*maws.Conn]struct{} // set of live connections
}

// HandleOpen registers a newly connected client and logs the current total
func (r *chatRoom) HandleOpen(c *maws.Conn) {
	r.mu.Lock()
	r.conns[c] = struct{}{}
	r.mu.Unlock()
	log.Printf("[+] %s  (total: %d)", c.NetConn().RemoteAddr(), r.count())
}

// Handle broadcasts an incoming message to every connected client
func (r *chatRoom) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	// Snapshot peers under the lock, then admit each write to its bounded Engine queue
	r.mu.Lock()
	peers := make([]*maws.Conn, 0, len(r.conns))
	for conn := range r.conns {
		peers = append(peers, conn)
	}
	r.mu.Unlock()

	// Frame and compress the message once for every peer
	msg, err := maws.NewPreparedMessage(typ, data)
	if err != nil {
		return err
	}
	for _, peer := range peers {
		if err := peer.WritePreparedMessage(msg); err != nil {
			r.remove(peer)
			_ = peer.CloseNow()
		}
	}
	return nil
}

// HandleClose removes a disconnected client and logs why it left
func (r *chatRoom) HandleClose(c *maws.Conn, err error) {
	r.remove(c)

	// Log the peer close status when available, otherwise the teardown cause
	if code := maws.CloseStatus(err); code != maws.StatusNoClose {
		log.Printf("[-] %s  close %d  (total: %d)", c.NetConn().RemoteAddr(), code, r.count())
		return
	}
	log.Printf("[-] %s  %v  (total: %d)", c.NetConn().RemoteAddr(), err, r.count())
}

func (r *chatRoom) remove(c *maws.Conn) {
	r.mu.Lock()
	delete(r.conns, c)
	r.mu.Unlock()
}

func (r *chatRoom) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", ":9003")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("maws chat server listening on %s", ln.Addr())
	if err := serve(ctx, ln); err != nil {
		log.Fatal(err)
	}
	log.Println("server stopped")
}

func serve(ctx context.Context, ln net.Listener) error {
	room := &chatRoom{conns: make(map[*maws.Conn]struct{})}
	eng, err := maws.NewEngine(room, maws.EngineOptions{Upgrader: maws.Upgrader{Compression: true}})
	if err != nil {
		_ = ln.Close()
		return err
	}
	serveErr := graceful.Serve(ctx, ln, eng.Handler(), nil)
	return errors.Join(serveErr, eng.Close())
}
