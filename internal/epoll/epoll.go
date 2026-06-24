package epoll

import "errors"

var ErrUnsupported = errors.New("epoll: unsupported platform")

type Event uint32

const (
	Readable Event = 1 << iota
	Writable
	PeerClosed
	Error
)

type Ready struct {
	FD     int
	Events Event
}
