//go:build !linux

package maws

import (
	"errors"
	"fmt"
	"net/http"
	"sync"
)

var errEngineShutdown = errors.New("ws: engine shutting down")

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

func (e *Engine) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := e.upgrader.Upgrade(w, r)
		if err != nil {
			return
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
		scratch := []byte{}
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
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

func (e *Engine) shuttingDown() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closed
}

func (e *Engine) Count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return int(e.count)
}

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
