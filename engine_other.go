//go:build !linux

package ws

import (
	"net/http"
	"sync"
)

// engine_other.go is the non-Linux fallback for the event-driven runtime: epoll
// does not exist off Linux, so the Engine runs the SAME public API over a
// goroutine-per-connection loop driving the blocking Conn. It is a fully working
// implementation (not a stub) so code written against the Engine compiles and
// runs on every platform; on Linux engine_linux.go provides the epoll event loop
// instead. The Handler / OpenHandler / CloseHandler / EngineOptions types are
// shared (engine.go).

// Engine is the goroutine-per-conn fallback runtime. Construct it with NewEngine
// and mount Engine.Handler() on an HTTP mux. It is safe for concurrent use.
type Engine struct {
	handler      Handler
	openHandler  OpenHandler
	closeHandler CloseHandler
	upgrader     Upgrader
	readLimit    int64

	mu     sync.Mutex
	conns  map[*Conn]struct{}
	count  int64
	closed bool
	wg     sync.WaitGroup
}

// NewEngine builds the fallback Engine. opts.Workers is ignored off Linux (there
// are no epoll shards); each connection gets its own goroutine.
func NewEngine(h Handler, opts EngineOptions) (*Engine, error) {
	e := &Engine{
		handler:   h,
		upgrader:  opts.Upgrader,
		readLimit: opts.Upgrader.maxMessageSize(),
		conns:     make(map[*Conn]struct{}),
	}
	if oh, ok := h.(OpenHandler); ok {
		e.openHandler = oh
	}
	if ch, ok := h.(CloseHandler); ok {
		e.closeHandler = ch
	}
	return e, nil
}

// Handler returns an http.Handler that upgrades the request to a blocking *Conn
// and serves it on a dedicated goroutine, then returns the HTTP goroutine.
func (e *Engine) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := e.upgrader.Upgrade(w, r)
		if err != nil {
			return // Upgrade already wrote the HTTP error response.
		}
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			_ = c.CloseNow()
			return
		}
		e.conns[c] = struct{}{}
		e.count++
		e.wg.Add(1)
		e.mu.Unlock()
		go e.serve(c)
	})
}

// serve runs the per-connection read loop: HandleOpen, then dispatch each
// complete message to Handle until a read error or a Handler error, then
// HandleClose and release the socket.
func (e *Engine) serve(c *Conn) {
	defer e.wg.Done()
	c.SetReadLimit(e.readLimit)
	if e.openHandler != nil {
		e.openHandler.HandleOpen(c)
	}
	var cause error
	for {
		mt, data, err := c.ReadMessage()
		if err != nil {
			cause = err
			break
		}
		if herr := e.handler.Handle(c, mt, data); herr != nil {
			cause = herr
			break
		}
	}
	if e.closeHandler != nil {
		e.closeHandler.HandleClose(c, cause)
	}
	_ = c.CloseNow()
	e.mu.Lock()
	delete(e.conns, c)
	e.count--
	e.mu.Unlock()
}

// Count returns the number of live connections.
func (e *Engine) Count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return int(e.count)
}

// Close gracefully shuts the Engine down: it stops accepting connections, hard-
// closes every live connection (unblocking its read loop), and waits for every
// serve goroutine to finish. It is idempotent.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	conns := make([]*Conn, 0, len(e.conns))
	for c := range e.conns {
		conns = append(conns, c)
	}
	e.mu.Unlock()
	for _, c := range conns {
		_ = c.CloseNow()
	}
	e.wg.Wait()
	return nil
}
