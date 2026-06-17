// Package epoll is the Linux epoll event-loop primitive that the event-driven
// Engine (M4) is built on. It wraps a single epoll instance plus a self-pipe
// waker behind a small, allocation-free API (Add/Mod/Del/Wait/Wake), and a
// helper (DupConnFD) that extracts a raw kernel fd from a net.Conn so the
// Engine can drive sockets through epoll instead of the Go runtime netpoller.
//
// Design at a glance (the full rationale lives in epoll_linux.go):
//
//   - Level-triggered, never edge-triggered (EPOLLET). On a Readable event the
//     caller reads until EAGAIN; on Writable it drains the queued tail. LT is
//     the simplest correct model and matches the spike that proved this pattern.
//   - A self-pipe (not eventfd — there is no syscall.Eventfd in the stdlib) is
//     registered in the epoll set so another goroutine can wake a Wait that is
//     blocked in EpollWait.
//   - stdlib ONLY: every primitive used here lives in package syscall. The
//     library go.mod stays dependency-free — golang.org/x/sys is NOT imported.
//
// The exported surface (Poller, Event, Ready, ErrUnsupported, New, DupConnFD)
// is defined for every platform: epoll_linux.go provides the real Linux
// implementation, epoll_other.go provides a stub whose New returns
// ErrUnsupported so the package compiles everywhere and the Engine can fall
// back to goroutine-per-conn off Linux.
package epoll

import "errors"

// ErrUnsupported is returned by New (and every Poller method) on non-Linux
// platforms, where epoll does not exist. Callers treat it as the signal to
// fall back to a goroutine-per-conn engine.
var ErrUnsupported = errors.New("epoll: unsupported platform")

// Event is a bitmask of the conditions a caller can register interest in and
// that Wait reports back. The flag values are an internal contract and carry
// no relationship to the raw EPOLL* bits — translation happens at the syscall
// boundary so the rest of the Engine never sees platform constants.
type Event uint32

const (
	// Readable indicates the fd has data to read (or EOF/peer-close to
	// observe). Maps to EPOLLIN on the way in.
	Readable Event = 1 << iota
	// Writable indicates the fd can accept more writes without blocking. Maps
	// to EPOLLOUT. Arm this only while a write is actually pending and disarm
	// it the instant the write queue drains — see the EPOLLOUT-spin note in
	// epoll_linux.go.
	Writable
	// PeerClosed indicates the peer half-closed or fully closed the
	// connection (decoded from EPOLLRDHUP/EPOLLHUP). It is report-only: the
	// poller always watches for it, so it cannot be passed to Add/Mod.
	PeerClosed
	// Error indicates an error condition on the fd (decoded from EPOLLERR).
	// Also report-only.
	Error
)

// Ready is one decoded epoll readiness notification: the fd that is ready and
// the set of conditions that fired on it. Wait fills a caller-owned []Ready so
// the hot path performs no per-call allocation.
type Ready struct {
	FD     int
	Events Event
}
