// Package epoll is a minimal, allocation-free wrapper over the Linux epoll(7)
// facility for waiting on readiness across many connection file descriptors.
package epoll

import "errors"

// ErrUnsupported is returned by every Poller operation on non-Linux platforms,
// where epoll is unavailable.
var ErrUnsupported = errors.New("epoll: unsupported platform")

// Event is a bitmask of readiness and error conditions for a file descriptor.
type Event uint32

const (
	Readable   Event = 1 << iota // data is available to read
	Writable                     // the fd can accept more writes
	PeerClosed                   // the peer closed or half-closed its end
	Error                        // an error condition occurred on the fd
)

// Ready reports a file descriptor and the set of events that fired on it.
type Ready struct {
	FD     int
	Events Event
}
