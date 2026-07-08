//go:build !linux

package maws

import (
	"errors"
	"fmt"
	"net/http"
	"sync"
)

// errEngineShutdown replaces the underlying read error during shutdown so
// handlers can distinguish it from peer loss.
var errEngineShutdown = errors.New("ws: engine shutting down")

// Engine is the portable fallback used on every platform other than Linux:
// instead of a shared epoll reactor it runs one goroutine per connection,
// blocking in ReadMessage. It exposes the same public API as the Linux engine.
type Engine struct {
	handler      Handler
	openHandler  OpenHandler
	closeHandler CloseHandler
	upgrader     Upgrader
	readLimit    int64

	mu     sync.Mutex         // guards conns, count and closed
	conns  map[*Conn]struct{} // set of live connections
	count  int64
	closed bool
	wg     sync.WaitGroup // tracks per-connection serve goroutines
}

// NewEngine constructs an Engine. On this platform per-connection goroutines are
// started lazily by Handler as connections are accepted.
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

// Handler returns an http.Handler that upgrades each request and hands the
// resulting connection to a dedicated serve goroutine.
func (e *Engine) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := e.upgrader.Upgrade(w, r)
		if err != nil {
			return
		}
		e.mu.Lock()
		// Reject connections racing in after Close so the WaitGroup never awaits
		// a goroutine it will not see finish.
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

// serve runs the read loop for a single connection until it errors or the engine
// shuts down, then invokes the close handler. It always deregisters the
// connection and releases the WaitGroup on return.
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
	// Isolate open/read/handle so a handler panic becomes a teardown cause
	// rather than crashing the process, while the close handler below still runs.
	func() {
		defer func() {
			if r := recover(); r != nil {
				cause = fmt.Errorf("ws: handler panic: %v", r)
			}
		}()
		if e.openHandler != nil {
			e.openHandler.HandleOpen(c)
		}
		// scratch is reused across messages; Handle borrows it only for the call.
		scratch := []byte{}
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				// Map a shutdown read failure to a stable cause.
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
		// A close-handler panic must not escape serve.
		func() {
			defer func() { _ = recover() }()
			e.closeHandler.HandleClose(c, cause)
		}()
	}
}

// shuttingDown reports whether Close has been called.
func (e *Engine) shuttingDown() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closed
}

// Count returns the number of currently live connections.
func (e *Engine) Count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return int(e.count)
}

// Close stops accepting connections, force-closes every live connection, and
// blocks until all serve goroutines finish. Idempotent.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	// Snapshot under the lock, close outside it: CloseNow wakes serve goroutines
	// whose deferred cleanup also takes e.mu, so holding it here would deadlock.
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
