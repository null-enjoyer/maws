//go:build !linux

package epoll

import "net"

// This stub mirrors the Linux exported surface so the package compiles on every
// platform. epoll is Linux-only, so New (and every method) reports
// ErrUnsupported; the Engine treats that as the signal to fall back to a
// goroutine-per-conn implementation off Linux. Keeping the surface identical
// means non-Linux builds type-check the Engine's epoll call sites without
// build-tagging the Engine itself.

// Poller is the non-Linux stub. It holds no state and every method fails fast.
type Poller struct{}

// New always fails off Linux. See ErrUnsupported.
func New() (*Poller, error) { return nil, ErrUnsupported }

// Add is unsupported off Linux.
func (p *Poller) Add(fd int, events Event) error { return ErrUnsupported }

// Mod is unsupported off Linux.
func (p *Poller) Mod(fd int, events Event) error { return ErrUnsupported }

// Del is unsupported off Linux.
func (p *Poller) Del(fd int) error { return ErrUnsupported }

// Wait is unsupported off Linux.
func (p *Poller) Wait(into []Ready, timeoutMs int) (n int, err error) { return 0, ErrUnsupported }

// Wake is unsupported off Linux.
func (p *Poller) Wake() error { return ErrUnsupported }

// Close is unsupported off Linux.
func (p *Poller) Close() error { return ErrUnsupported }

// DupConnFD is unsupported off Linux.
func DupConnFD(c net.Conn) (int, error) { return 0, ErrUnsupported }
