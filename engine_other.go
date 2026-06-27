//go:build !linux

package maws

import (
	"errors"
	"fmt"
	"net/http"
	"sync"
)

// errEngineShutdown reports that the engine is closing; it replaces the
// underlying read error so handlers can distinguish shutdown from peer loss.
var errEngineShutdown = errors.New("ws: engine shutting down")

// Engine is the portable fallback implementation used on every platform other
// than Linux. Instead of a shared epoll reactor it runs one goroutine per
// connection, blocking in ReadMessage. It exposes the same public API as the
// Linux engine so callers are source-compatible across platforms.
type Engine struct {
	handler      Handler      // required per-message callback
	openHandler  OpenHandler  // optional open callback (nil if unimplemented)
	closeHandler CloseHandler // optional close callback (nil if unimplemented)
	upgrader     Upgrader     // handshake configuration
	readLimit    int64        // max message size applied to each connection

	mu     sync.Mutex         // guards conns, count and closed
	conns  map[*Conn]struct{} // set of live connections
	count  int64              // number of live connections
	closed bool               // true once Close has been called
	wg     sync.WaitGroup     // tracks per-connection serve goroutines
}

// NewEngine constructs an Engine. On this platform it only wires up the
// handler interfaces and connection set; the per-connection goroutines are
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
		// Reject connections that race in after Close has begun so we do
		// not leak a goroutine the WaitGroup would never see finish.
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

// serve runs the read loop for a single connection until it errors or the
// engine shuts down, then invokes the close handler. It always cleans up the
// connection registration and releases the WaitGroup on return.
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
	// Isolate the open/read/handle sequence so a handler panic becomes a
	// teardown cause rather than crashing the process, while still allowing
	// the close handler below to run.
	func() {
		defer func() {
			if r := recover(); r != nil {
				cause = fmt.Errorf("ws: handler panic: %v", r)
			}
		}()
		if e.openHandler != nil {
			e.openHandler.HandleOpen(c)
		}
		// scratch is reused across messages; Handle borrows it only for
		// the duration of the call (see Handler.Handle's ownership rule).
		scratch := []byte{}
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				// Map a read failure during shutdown to a stable cause so
				// handlers see errEngineShutdown rather than the raw error.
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
		// A panic in the close handler must not escape serve.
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

// Close stops accepting new connections, force-closes every live connection,
// and blocks until all serve goroutines have finished. It is idempotent.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	// Snapshot the connection set under the lock, then close outside it:
	// CloseNow wakes serve goroutines whose deferred cleanup also takes
	// e.mu, so holding it here would deadlock.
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
