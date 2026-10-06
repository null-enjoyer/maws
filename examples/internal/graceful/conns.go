// Package graceful coordinates shutdown of hijacked example connections
package graceful

import (
	"context"
	"sync"
	"time"
)

// Conns tracks hijacked connections, which net/http Server.Shutdown does not close
type Conns struct {
	mu        sync.Mutex
	accepting bool
	next      uint64
	conns     map[uint64]connection
	done      chan struct{}
}

type connection struct {
	closeFrame func(time.Time)
	closeNow   func()
}

// NewConns creates an accepting connection tracker
func NewConns() *Conns {
	return &Conns{accepting: true, conns: make(map[uint64]connection), done: make(chan struct{})}
}

// StopAdmission rejects connections that finish upgrading during shutdown
func (c *Conns) StopAdmission() {
	c.mu.Lock()
	c.accepting = false
	if len(c.conns) == 0 {
		select {
		case <-c.done:
		default:
			close(c.done)
		}
	}
	c.mu.Unlock()
}

// Track registers a hijacked connection and returns its cleanup function
func (c *Conns) Track(closeFrame func(time.Time), closeNow func()) (func(), bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.accepting {
		return nil, false
	}
	c.next++
	id := c.next
	c.conns[id] = connection{closeFrame: closeFrame, closeNow: closeNow}
	return func() { c.remove(id) }, true
}

func (c *Conns) remove(id uint64) {
	c.mu.Lock()
	delete(c.conns, id)
	if !c.accepting && len(c.conns) == 0 {
		select {
		case <-c.done:
		default:
			close(c.done)
		}
	}
	c.mu.Unlock()
}

// Shutdown stops admission, asks each peer to close, and force-closes peers that outlive ctx
func (c *Conns) Shutdown(ctx context.Context) {
	c.mu.Lock()
	c.accepting = false
	peers := make([]connection, 0, len(c.conns))
	for _, conn := range c.conns {
		peers = append(peers, conn)
	}
	if len(peers) == 0 {
		select {
		case <-c.done:
		default:
			close(c.done)
		}
	}
	c.mu.Unlock()

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now()
	}
	var closeFrames sync.WaitGroup
	closeFrames.Add(len(peers))
	for _, conn := range peers {
		go func() {
			defer closeFrames.Done()
			conn.closeFrame(deadline)
		}()
	}
	select {
	case <-c.done:
		closeFrames.Wait()
		return
	case <-ctx.Done():
	}
	for _, conn := range peers {
		conn.closeNow()
	}
	<-c.done
	closeFrames.Wait()
}
