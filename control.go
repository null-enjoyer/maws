package maws

import (
	"context"
	"encoding/binary"
	"net"
	"sync"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

type controlState struct {
	mu      sync.Mutex
	ping    func([]byte) error
	pong    func([]byte) error
	next    uint64
	pending map[string]chan struct{}
	done    chan struct{}
	closed  bool
}

var closedControl = func() *controlState {
	s := &controlState{done: make(chan struct{}), closed: true}
	close(s.done)
	return s
}()

func (c *Conn) controlState() *controlState {
	if s := c.control.Load(); s != nil {
		return s
	}
	s := &controlState{done: make(chan struct{})}
	if c.control.CompareAndSwap(nil, s) {
		return s
	}
	return c.control.Load()
}

func (c *Conn) stopControl() {
	if c.control.CompareAndSwap(nil, closedControl) {
		return
	}
	s := c.control.Load()
	if s == closedControl {
		return
	}
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.done)
	}
	s.mu.Unlock()
}

// SetPingHandler replaces the ping reply handler. Nil restores default handling.
// Without a custom handler, maws replies with a pong carrying the same payload.
// The handler runs on the reader or Engine loop and must not block. Its payload
// is borrowed for the call. A returned error terminates reading.
func (c *Conn) SetPingHandler(h func([]byte) error) {
	s := c.controlState()
	if s == closedControl {
		return
	}
	s.mu.Lock()
	if !s.closed {
		s.ping = h
	}
	s.mu.Unlock()
}

// SetPongHandler observes incoming pongs, including [Conn.PingContext] replies.
// The handler follows [Conn.SetPingHandler]'s execution and payload rules. Nil disables it.
func (c *Conn) SetPongHandler(h func([]byte) error) {
	s := c.controlState()
	if s == closedControl {
		return
	}
	s.mu.Lock()
	if !s.closed {
		s.pong = h
	}
	s.mu.Unlock()
}

func (c *Conn) pingHandler() func([]byte) error {
	s := c.control.Load()
	if s == nil || s == closedControl {
		return nil
	}
	s.mu.Lock()
	h := s.ping
	s.mu.Unlock()
	return h
}

func (c *Conn) handlePong(data []byte) error {
	s := c.control.Load()
	if s == nil || s == closedControl {
		return nil
	}
	s.mu.Lock()
	h := s.pong
	s.mu.Unlock()
	if h != nil {
		if err := h(data); err != nil {
			return err
		}
	}
	s.mu.Lock()
	if waiter := s.pending[string(data)]; waiter != nil {
		delete(s.pending, string(data))
		close(waiter)
	}
	s.mu.Unlock()
	return nil
}

// Pong sends a pong with at most 125 bytes of application data
func (c *Conn) Pong(data []byte) error {
	return c.writeControl(frame.OpPong, data)
}

// PingContext sends a unique ping and waits for its matching pong. A blocking
// [Conn] needs a concurrent reader. Do not call this from a reader or Engine callback.
// Cancellation during a transport write closes the connection to interrupt I/O.
// Cancellation while waiting for the write lock or pong leaves it open.
func (c *Conn) PingContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := c.controlState()
	if s == closedControl {
		return net.ErrClosed
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return net.ErrClosed
	}
	s.next++
	var payload [16]byte
	copy(payload[:], "mawsPNG")
	binary.BigEndian.PutUint64(payload[8:], s.next)
	key := string(payload[:])
	waiter := make(chan struct{})
	if s.pending == nil {
		s.pending = make(map[string]chan struct{})
	}
	s.pending[key] = waiter
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.pending, key)
		s.mu.Unlock()
	}()

	if err := c.writePingContext(ctx, s.done, payload[:]); err != nil {
		return err
	}
	select {
	case <-waiter:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return net.ErrClosed
	}
}

func (c *Conn) writePingContext(ctx context.Context, closed <-chan struct{}, data []byte) error {
	if !c.mu.TryLock() {
		// Only contended control writes poll, keeping the data-path mutex unchanged
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-closed:
				return net.ErrClosed
			case <-ticker.C:
			}
			if c.mu.TryLock() {
				break
			}
		}
	}
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-closed:
		return net.ErrClosed
	default:
	}
	if ctx.Done() == nil {
		return c.writeControlLocked(frame.OpPing, data)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.CloseNow()
		close(done)
	})
	err := c.writeControlLocked(frame.OpPing, data)
	if !stop() {
		<-done
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
