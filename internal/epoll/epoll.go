// Package epoll is a minimal, allocation-free wrapper over Linux epoll(7) for
// waiting on readiness across many connection file descriptors
package epoll

import "errors"

// ErrUnsupported is returned by every Poller operation on non-Linux platforms
var ErrUnsupported = errors.New("epoll: unsupported platform")

// Event is a bitmask of readiness and error conditions for a file descriptor
type Event uint32

// Readable, Writable, PeerClosed and Error are the readiness and error
// conditions reported for a watched file descriptor
const (
	Readable Event = 1 << iota
	Writable
	PeerClosed
	Error
)

// Ready reports a file descriptor and the set of events that fired on it
type Ready struct {
	FD     int
	Events Event
}
