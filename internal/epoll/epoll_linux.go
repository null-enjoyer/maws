//go:build linux

package epoll

import (
	"errors"
	"net"
	"syscall"
)

var errNotSyscallConn = errors.New("epoll: net.Conn does not implement syscall.Conn")

type Poller struct {
	epfd  int
	pipeR int
	pipeW int

	events []syscall.EpollEvent

	pipeBuf [64]byte
}

func New() (*Poller, error) {
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}

	var pipe [2]int
	if err := syscall.Pipe2(pipe[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		syscall.Close(epfd)
		return nil, err
	}

	p := &Poller{epfd: epfd, pipeR: pipe[0], pipeW: pipe[1]}

	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(pipe[0])}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, pipe[0], &ev); err != nil {
		syscall.Close(epfd)
		syscall.Close(pipe[0])
		syscall.Close(pipe[1])
		return nil, err
	}
	return p, nil
}

func (p *Poller) Add(fd int, events Event) error {
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_ADD, fd, &ev)
}

func (p *Poller) Mod(fd int, events Event) error {
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
}

func (p *Poller) Del(fd int) error {
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_DEL, fd, nil)
}

func (p *Poller) Wait(into []Ready, timeoutMs int) (n int, err error) {
	if len(into) == 0 {
		return 0, nil
	}
	if cap(p.events) < len(into) {
		p.events = make([]syscall.EpollEvent, len(into))
	}
	evs := p.events[:len(into)]

	got, werr := syscall.EpollWait(p.epfd, evs, timeoutMs)
	if werr != nil {
		if werr == syscall.EINTR {
			return 0, nil
		}
		return 0, werr
	}

	out := 0
	for i := 0; i < got; i++ {
		e := evs[i]
		fd := int(e.Fd)
		if fd == p.pipeR {
			p.drainPipe()
			continue
		}
		into[out] = Ready{FD: fd, Events: fromEpoll(e.Events)}
		out++
	}
	return out, nil
}

func (p *Poller) Wake() error {
	var b [1]byte
	_, err := syscall.Write(p.pipeW, b[:])
	if err == syscall.EAGAIN {
		return nil
	}
	return err
}

func (p *Poller) Close() error {
	err := syscall.Close(p.epfd)
	if e := syscall.Close(p.pipeR); e != nil && err == nil {
		err = e
	}
	if e := syscall.Close(p.pipeW); e != nil && err == nil {
		err = e
	}
	return err
}

func (p *Poller) drainPipe() {
	for {
		n, err := syscall.Read(p.pipeR, p.pipeBuf[:])
		if err != nil || n <= 0 || n < len(p.pipeBuf) {
			return
		}
	}
}

func toEpoll(e Event) uint32 {
	var ev uint32
	if e&Readable != 0 {
		ev |= syscall.EPOLLIN
	}
	if e&Writable != 0 {
		ev |= syscall.EPOLLOUT
	}
	return ev
}

func fromEpoll(ev uint32) Event {
	var e Event
	if ev&syscall.EPOLLIN != 0 {
		e |= Readable
	}
	if ev&syscall.EPOLLOUT != 0 {
		e |= Writable
	}
	if ev&(syscall.EPOLLRDHUP|syscall.EPOLLHUP) != 0 {
		e |= PeerClosed
	}
	if ev&syscall.EPOLLERR != 0 {
		e |= Error
	}
	return e
}

func DupConnFD(c net.Conn) (int, error) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return 0, errNotSyscallConn
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return 0, err
	}
	var dup int
	var dupErr error
	if err := raw.Control(func(fd uintptr) {
		dup, dupErr = syscall.Dup(int(fd))
	}); err != nil {
		return 0, err
	}
	if dupErr != nil {
		return 0, dupErr
	}
	syscall.CloseOnExec(dup)
	return dup, nil
}
