//go:build !linux

package epoll

import "net"

// On non-Linux platforms epoll is unavailable, so Poller is an empty stub and
// every method returns ErrUnsupported. This keeps the module buildable on all
// platforms while the epoll-backed engine runs only on Linux.
type Poller struct{}

func New() (*Poller, error) { return nil, ErrUnsupported }

func (p *Poller) Add(fd int, events Event) error { return ErrUnsupported }

func (p *Poller) Mod(fd int, events Event) error { return ErrUnsupported }

func (p *Poller) Del(fd int) error { return ErrUnsupported }

func (p *Poller) Wait(into []Ready, timeoutMs int) (n int, err error) { return 0, ErrUnsupported }

func (p *Poller) Wake() error { return ErrUnsupported }

func (p *Poller) Close() error { return ErrUnsupported }

func DupConnFD(c net.Conn) (int, error) { return 0, ErrUnsupported }
