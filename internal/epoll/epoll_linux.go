//go:build linux

package epoll

import (
	"errors"
	"net"
	"syscall"
)

// errNotSyscallConn is returned by DupConnFD when a net.Conn does not expose
// its underlying file descriptor.
var errNotSyscallConn = errors.New("epoll: net.Conn does not implement syscall.Conn")

// Poller wraps a Linux epoll instance together with a self-pipe used to
// interrupt a blocked Wait from another goroutine (see Wake). All descriptors
// are watched in level-triggered mode (EPOLLET is never set).
type Poller struct {
	epfd  int // the epoll instance fd
	pipeR int // read end of the self-pipe, registered with epoll
	pipeW int // write end of the self-pipe, written by Wake

	events []syscall.EpollEvent // scratch buffer reused across Wait calls to stay allocation-free

	pipeBuf [64]byte // scratch buffer for draining the self-pipe
}

// New creates a Poller, allocating an epoll instance and a non-blocking
// self-pipe whose read end is registered so Wake can unblock Wait.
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

	// Register the read end so a byte written by Wake makes EpollWait return.
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(pipe[0])}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, pipe[0], &ev); err != nil {
		syscall.Close(epfd)
		syscall.Close(pipe[0])
		syscall.Close(pipe[1])
		return nil, err
	}
	return p, nil
}

// Add registers fd for the requested events. EPOLLRDHUP is always included so
// the poller observes a peer half-close even when only Readable/Writable was
// asked for.
func (p *Poller) Add(fd int, events Event) error {
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_ADD, fd, &ev)
}

// Mod changes the events watched for an already-registered fd. As in Add,
// EPOLLRDHUP is always included.
func (p *Poller) Mod(fd int, events Event) error {
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
}

// Del removes fd from the poller.
func (p *Poller) Del(fd int) error {
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_DEL, fd, nil)
}

// Wait blocks for up to timeoutMs (-1 blocks forever, 0 returns immediately)
// and copies the ready descriptors into into, returning how many were written.
// Wake-ups delivered through the internal self-pipe are consumed silently and
// never surface to the caller.
func (p *Poller) Wait(into []Ready, timeoutMs int) (n int, err error) {
	if len(into) == 0 {
		return 0, nil
	}
	// Grow (never shrink) the scratch buffer so steady-state calls allocate nothing.
	if cap(p.events) < len(into) {
		p.events = make([]syscall.EpollEvent, len(into))
	}
	evs := p.events[:len(into)]

	got, werr := syscall.EpollWait(p.epfd, evs, timeoutMs)
	if werr != nil {
		// EINTR is a benign interruption; report no events and let the caller retry.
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
			// A Wake byte arrived: drain it and drop the event from the output.
			p.drainPipe()
			continue
		}
		into[out] = Ready{FD: fd, Events: fromEpoll(e.Events)}
		out++
	}
	return out, nil
}

// Wake unblocks a goroutine currently parked in Wait by writing one byte to the
// self-pipe. It is safe to call concurrently from any goroutine.
func (p *Poller) Wake() error {
	var b [1]byte
	_, err := syscall.Write(p.pipeW, b[:])
	// A full pipe (EAGAIN) means unread wake bytes are already pending, so Wait
	// will return anyway; treat that as success.
	if err == syscall.EAGAIN {
		return nil
	}
	return err
}

// Close releases the epoll instance and both ends of the self-pipe, returning
// the first error encountered.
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

// drainPipe empties the non-blocking self-pipe. A short read (fewer bytes than
// the buffer), EOF, or error means the pipe is empty, so it stops there instead
// of issuing another read that would only return EAGAIN.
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

// fromEpoll maps epoll event bits back to Event flags; both EPOLLRDHUP and
// EPOLLHUP collapse into PeerClosed.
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

// DupConnFD duplicates the underlying socket fd of c so the poller can watch it
// independently of the net.Conn. The dup is needed because the caller may close
// c (returning its fd to the Go runtime) while the poller keeps using the copy.
// The fd is obtained via RawConn.Control to avoid racing the runtime's own use
// of it, and the duplicate is marked close-on-exec.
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
