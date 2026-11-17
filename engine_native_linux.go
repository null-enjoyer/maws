//go:build linux

package maws

import (
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/null-enjoyer/maws/internal/epoll"
)

// ServeNative accepts plaintext TCP WebSockets using Linux accept4. It owns ln
// and applies the same handshake limits as [Engine.Serve].
// The listener must have no accept deadline for the duration of the call.
//
// TCP_NODELAY and keepalive settings match ln.AcceptTCP. [Engine.Close] wakes the listener
// immediately. Closing ln directly can take up to 100 ms to wake an idle acceptor.
func (e *Engine) ServeNative(ln *net.TCPListener) error {
	if e.closed.Load() {
		_ = ln.Close()
		return net.ErrClosed
	}
	raw, err := ln.SyscallConn()
	if err != nil {
		_ = ln.Close()
		return err
	}
	p, err := epoll.New()
	if err != nil {
		_ = ln.Close()
		return err
	}
	var addErr error
	if err = raw.Control(func(fd uintptr) { addErr = p.Add(int(fd), epoll.Readable) }); err == nil {
		err = addErr
	}
	if err != nil {
		_ = ln.Close()
		_ = p.Close()
		return err
	}
	listener := &nativeTCPListener{TCPListener: ln, raw: raw, poller: p}
	return e.serveListener(listener, engineHeaderLimit, engineHandshakeTimeout)
}

type nativeTCPListener struct {
	*net.TCPListener
	raw     syscall.RawConn
	poller  *epoll.Poller
	options []acceptedTCPOption // nil until the first ordinary accept
}

func (ln *nativeTCPListener) Close() error {
	err := ln.TCPListener.Close()
	_ = ln.poller.Wake()
	return err
}

func (ln *nativeTCPListener) Accept() (net.Conn, error) {
	if ln.options == nil {
		c, err := ln.AcceptTCP()
		if err != nil {
			return nil, err
		}
		ln.options, err = acceptedTCPOptions(c)
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		return c, nil
	}
	var event [1]epoll.Ready
	for {
		var fd int
		var peer syscall.Sockaddr
		var acceptErr error
		err := ln.raw.Control(func(listenerFD uintptr) {
			fd, peer, acceptErr = syscall.Accept4(int(listenerFD), syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC)
		})
		if err != nil {
			return nil, err
		}
		switch acceptErr {
		case nil:
			for _, o := range ln.options {
				if err := syscall.SetsockoptInt(fd, o.level, o.option, o.value); err != nil {
					_ = syscall.Close(fd)
					return nil, err
				}
			}
			return newNativeHandshakeConn(fd, peer)
		case syscall.EINTR, syscall.ECONNABORTED:
			continue
		case syscall.EAGAIN:
			if _, err := ln.poller.Wait(event[:], enginePollTimeoutMs); err != nil {
				return nil, err
			}
		default:
			return nil, acceptErr
		}
	}
}

type acceptedTCPOption struct{ level, option, value int }

// Go configures accepted sockets from private ListenConfig state. Read the
// effective kernel values once, including changes made by ListenConfig.Control.
func acceptedTCPOptions(first *net.TCPConn) ([]acceptedTCPOption, error) {
	raw, err := first.SyscallConn()
	if err != nil {
		return nil, err
	}
	options := []acceptedTCPOption{
		{syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 0},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE, 0},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPINTVL, 0},
		{syscall.IPPROTO_TCP, syscall.TCP_KEEPCNT, 0},
		{syscall.SOL_SOCKET, syscall.SO_KEEPALIVE, 0},
	}
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		for i := range options {
			o := &options[i]
			o.value, sockErr = syscall.GetsockoptInt(int(fd), o.level, o.option)
			if sockErr != nil {
				return
			}
		}
	}); err != nil {
		return nil, err
	}
	return options, sockErr
}

func nativeTCPAddr(sa syscall.Sockaddr) *net.TCPAddr {
	switch a := sa.(type) {
	case *syscall.SockaddrInet4:
		return &net.TCPAddr{IP: a.Addr[:], Port: a.Port}
	case *syscall.SockaddrInet6:
		zone := ""
		if a.ZoneId != 0 {
			if iface, err := net.InterfaceByIndex(int(a.ZoneId)); err == nil {
				zone = iface.Name
			} else {
				zone = strconv.Itoa(int(a.ZoneId))
			}
		}
		return &net.TCPAddr{IP: a.Addr[:], Port: a.Port, Zone: zone}
	default:
		return nil
	}
}

// The handshake goroutine owns reads, writes and deadline changes. Shutdown
// may call Close concurrently. The mutex pins raw syscall use against Close
// and the release of fd to the shard. Once a read/write would block, os.File
// owns the descriptor and the runtime handles parking, deadlines and Close.
type nativeHandshakeConn struct {
	mu                          sync.Mutex
	fd                          int
	file                        *os.File
	local, remote               *net.TCPAddr
	readDeadline, writeDeadline time.Time
}

func newNativeHandshakeConn(fd int, peer syscall.Sockaddr) (net.Conn, error) {
	local, err := syscall.Getsockname(fd)
	if err != nil {
		_ = syscall.Close(fd)
		return nil, err
	}
	raddr, laddr := nativeTCPAddr(peer), nativeTCPAddr(local)
	if raddr == nil || laddr == nil {
		_ = syscall.Close(fd)
		return nil, syscall.EAFNOSUPPORT
	}
	return &nativeHandshakeConn{fd: fd, local: laddr, remote: raddr}, nil
}

func (c *nativeHandshakeConn) LocalAddr() net.Addr  { return c.local }
func (c *nativeHandshakeConn) RemoteAddr() net.Addr { return c.remote }

func (c *nativeHandshakeConn) makePollableLocked() error {
	c.file = os.NewFile(uintptr(c.fd), "websocket handshake")
	if err := c.file.SetReadDeadline(c.readDeadline); err != nil {
		return err
	}
	return c.file.SetWriteDeadline(c.writeDeadline)
}

func (c *nativeHandshakeConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if c.fd < 0 {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	if c.file == nil {
		if !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline) {
			c.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		n, err := syscall.Read(c.fd, p)
		for err == syscall.EINTR {
			n, err = syscall.Read(c.fd, p)
		}
		if err != syscall.EAGAIN {
			c.mu.Unlock()
			if err != nil {
				return 0, err
			}
			if n == 0 && len(p) > 0 {
				return 0, io.EOF
			}
			return n, nil
		}
		if err := c.makePollableLocked(); err != nil {
			c.mu.Unlock()
			return 0, err
		}
	}
	file := c.file
	c.mu.Unlock()
	return file.Read(p)
}

func (c *nativeHandshakeConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if c.fd < 0 {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}
	written := 0
	if c.file == nil {
		if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
			c.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		n, err := syscall.Write(c.fd, p)
		for err == syscall.EINTR {
			n, err = syscall.Write(c.fd, p)
		}
		if n > 0 {
			written = n
		}
		if written == len(p) || (err != nil && err != syscall.EAGAIN) {
			c.mu.Unlock()
			return written, err
		}
		if err := c.makePollableLocked(); err != nil {
			c.mu.Unlock()
			return written, err
		}
	}
	file := c.file
	c.mu.Unlock()
	n, err := file.Write(p[written:])
	return written + n, err
}

func (c *nativeHandshakeConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return net.ErrClosed
	}
	c.readDeadline, c.writeDeadline = t, t
	if c.file != nil {
		return c.file.SetDeadline(t)
	}
	return nil
}

func (c *nativeHandshakeConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return net.ErrClosed
	}
	c.readDeadline = t
	if c.file != nil {
		return c.file.SetReadDeadline(t)
	}
	return nil
}

func (c *nativeHandshakeConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return net.ErrClosed
	}
	c.writeDeadline = t
	if c.file != nil {
		return c.file.SetWriteDeadline(t)
	}
	return nil
}

func (c *nativeHandshakeConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return net.ErrClosed
	}
	fd := c.fd
	c.fd = -1
	if c.file != nil {
		return c.file.Close()
	}
	return syscall.Close(fd)
}

// releaseFD transfers the raw descriptor, or duplicates a pollable descriptor
// whose original must remain with os.File until its Close deregisters netpoll.
func (c *nativeHandshakeConn) releaseFD() (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return -1, net.ErrClosed
	}
	fd := c.fd
	if c.file != nil {
		dup, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_DUPFD_CLOEXEC, 0)
		if errno != 0 {
			return -1, errno
		}
		fd = int(dup)
		_ = c.file.Close()
	}
	c.fd = -1
	return fd, nil
}
