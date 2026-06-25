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

type chatRoom struct {
	mu    sync.Mutex
	conns map[*maws.Conn]struct{}
}

func (r *chatRoom) HandleOpen(c *maws.Conn) {
	r.mu.Lock()
	r.conns[c] = struct{}{}
	r.mu.Unlock()
	log.Printf("[+] %s  (total: %d)", c.NetConn().RemoteAddr(), r.count())
}

func (r *chatRoom) Handle(c *maws.Conn, typ maws.MessageType, data []byte) error {
	msg := make([]byte, len(data))
	copy(msg, data)

	r.mu.Lock()
	peers := make([]*maws.Conn, 0, len(r.conns))
	for conn := range r.conns {
		peers = append(peers, conn)
	}
	r.mu.Unlock()

	for _, peer := range peers {
		go func(p *maws.Conn) {
			_ = p.WriteMessage(typ, msg)
		}(peer)
	}
	return nil
}

func (r *chatRoom) HandleClose(c *maws.Conn, err error) {
	r.mu.Lock()
	delete(r.conns, c)
	r.mu.Unlock()

	if code := maws.CloseStatus(err); code != maws.StatusNoClose {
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
	room := &chatRoom{conns: make(map[*maws.Conn]struct{})}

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
		_ = srv.Shutdown(shutCtx)
		_ = eng.Close()
	}()

	log.Printf("maws chat server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}
