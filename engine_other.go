//go:build !linux

package ws

import (
	"errors"
	"fmt"
	"net/http"
	"sync"
)

// errEngineShutdown is the HandleClose cause reported when Engine.Close tears a
// connection down during graceful shutdown — parity with the Linux engine's
// errEngineShutdown sentinel (L5), so a portable CloseHandler sees the same
// "engine shutting down" cause on every platform instead of a raw
// use-of-closed-connection transport error.
var errEngineShutdown = errors.New("ws: engine shutting down")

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
//
// An application panic in HandleOpen or Handle is RECOVERED (H1): it becomes the
// close cause and the connection is torn down alone, rather than crashing the
// whole process (an unrecovered panic on any goroutine kills the program). The
// HandleClose call is likewise guarded so a panic there cannot crash the process.
// The cleanup (CloseNow + registry removal) runs via defer so it always happens.
func (e *Engine) serve(c *Conn) {
	defer e.wg.Done()
	defer func() {
		_ = c.CloseNow()
		e.mu.Lock()
		delete(e.conns, c)
		e.count--
		e.mu.Unlock()
	}()
	c.SetReadLimit(e.readLimit)

	var cause error
	func() {
		defer func() {
			if r := recover(); r != nil {
				cause = fmt.Errorf("ws: handler panic: %v", r)
			}
		}()
		if e.openHandler != nil {
			e.openHandler.HandleOpen(c)
		}
		// scratch mirrors the Linux engine's aliasing contract (H4): Handle is
		// handed a slice the loop REUSES across messages, so a handler that retains
		// data without copying is corrupted on EVERY platform (not just Linux),
		// making the bug visible in dev/CI off Linux. It starts non-nil so an empty
		// message is delivered as a non-nil zero-length slice, matching the engine.
		scratch := []byte{}
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				// During graceful shutdown the read was unblocked by Close's
				// CloseNow; report the explicit shutdown sentinel (L5 parity) rather
				// than the raw use-of-closed-connection transport error.
				if e.shuttingDown() {
					err = errEngineShutdown
				}
				cause = err
				return
			}
			scratch = append(scratch[:0], data...)
			if herr := e.handler.Handle(c, mt, scratch); herr != nil {
				cause = herr
				return
			}
		}
	}()

	if e.closeHandler != nil {
		func() {
			defer func() { _ = recover() }()
			e.closeHandler.HandleClose(c, cause)
		}()
	}
}

// shuttingDown reports whether Engine.Close has begun (the conns are being
// hard-closed), so serve can attribute a read failure to shutdown.
func (e *Engine) shuttingDown() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closed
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
