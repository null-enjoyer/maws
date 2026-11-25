//go:build linux

package epoll

import (
	"errors"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var errNotSyscallConn = errors.New("epoll: net.Conn does not implement syscall.Conn")

// errPollerClosed is returned by Add/Mod/Del once Close has run
var errPollerClosed = errors.New("epoll: poller closed")

// fDupFdCloexec is F_DUPFD_CLOEXEC (dup a descriptor as the lowest free fd >= arg3,
// close-on-exec). The stdlib syscall package does not export it on Linux
const fDupFdCloexec = 1030

// Native pollers share a process-wide limit, leaving one P for future Go
// and network wakes. Runtime pollers never switch to native waits.
var nativePollers atomic.Int32

// Poller wraps a Linux epoll instance and a self-pipe used to interrupt a
// blocked Wait from another goroutine (see Wake). Descriptors are watched
// level-triggered (EPOLLET is never set)
type Poller struct {
	epfd       int
	native     bool
	file       *os.File
	raw        syscall.RawConn
	waitFn     func(uintptr) bool
	waitN      int
	waitErr    error
	runtimeErr error
	pipeR      int // read end of the self-pipe, registered with epoll
	pipeW      int // write end, written by Wake

	// mu guards closed and serializes Add/Mod/Del/Wake against Close so an
	// off-loop caller cannot act on a descriptor a concurrent Close is tearing
	// down. Wait has one caller. The Engine joins it before closing its poller.
	mu     sync.Mutex
	closed bool

	events  []syscall.EpollEvent // reused across Wait calls to stay allocation-free
	pipeBuf [64]byte
}

// New creates a Poller with an epoll instance and a non-blocking self-pipe
// whose read end is registered so Wake can unblock Wait
func New() (*Poller, error) {
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}

	var pipe [2]int
	if err := syscall.Pipe2(pipe[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		_ = syscall.Close(epfd)
		return nil, err
	}

	p := &Poller{epfd: epfd, pipeR: pipe[0], pipeW: pipe[1]}

	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(pipe[0])}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, pipe[0], &ev); err != nil {
		_ = syscall.Close(epfd)
		_ = syscall.Close(pipe[0])
		_ = syscall.Close(pipe[1])
		return nil, err
	}
	if acquireNativePoller() {
		p.native = true
		return p, nil
	}
	if err := p.initRuntimePoll(); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

// acquireNativePoller reserves at most GOMAXPROCS-1 native poller leases
func acquireNativePoller() bool {
	for {
		n := nativePollers.Load()
		if n >= int32(runtime.GOMAXPROCS(0)-1) {
			return false
		}
		if nativePollers.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// retainNativePoller releases excess leases after GOMAXPROCS shrinks.
// Waits already in progress finish before the next check.
func (p *Poller) retainNativePoller() bool {
	for {
		n := nativePollers.Load()
		if n <= int32(runtime.GOMAXPROCS(0)-1) {
			return true
		}
		if nativePollers.CompareAndSwap(n, n-1) {
			p.native = false
			return false
		}
	}
}

// initRuntimePoll transfers the epoll descriptor to runtime-aware file ownership
func (p *Poller) initRuntimePoll() error {
	if err := syscall.SetNonblock(p.epfd, true); err != nil {
		return err
	}
	p.file = os.NewFile(uintptr(p.epfd), "maws-epoll")
	var err error
	p.raw, err = p.file.SyscallConn()
	if err != nil {
		return err
	}
	if err := p.file.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	p.waitFn = p.readReady
	return nil
}

// Add registers fd for the requested events. EPOLLRDHUP is always included so a
// peer half-close is observed even when only Readable/Writable was asked for
// Returns errPollerClosed once Close has run
func (p *Poller) Add(fd int, events Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errPollerClosed
	}
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_ADD, fd, &ev)
}

// Mod changes the events watched for an already-registered fd. Returns
// errPollerClosed once Close has run
func (p *Poller) Mod(fd int, events Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errPollerClosed
	}
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
}

// Del removes fd from the poller. Returns errPollerClosed once Close has run
func (p *Poller) Del(fd int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errPollerClosed
	}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_DEL, fd, nil)
}

// Wait blocks for up to timeoutMs (-1 blocks forever, 0 returns immediately)
// and copies the ready descriptors into into, returning how many were written
// Self-pipe wake-ups are consumed silently and never surface to the caller
func (p *Poller) Wait(into []Ready, timeoutMs int) (n int, err error) {
	if len(into) == 0 {
		return 0, nil
	}
	if p.runtimeErr != nil {
		return 0, p.runtimeErr
	}
	// Grow (never shrink) the scratch buffer so steady-state calls allocate nothing
	if cap(p.events) < len(into) {
		p.events = make([]syscall.EpollEvent, len(into))
	}
	p.events = p.events[:len(into)]
	evs := p.events
	if p.native && !p.retainNativePoller() {
		if err := p.initRuntimePoll(); err != nil {
			p.runtimeErr = err
			return 0, err
		}
	}
	kernelTimeout := 0
	var deadline time.Time
	if p.native {
		kernelTimeout = timeoutMs
	} else if timeoutMs > 0 {
		deadline = time.Now().Add(time.Duration(timeoutMs) * time.Millisecond)
	}
	got, werr := syscall.EpollWait(p.epfd, evs, kernelTimeout)
	if !p.native && got == 0 && werr == nil && timeoutMs != 0 {
		if err := p.file.SetReadDeadline(deadline); err != nil {
			return 0, err
		}
		if err := p.raw.Read(p.waitFn); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				return 0, nil
			}
			return 0, err
		}
		got, werr = p.waitN, p.waitErr
	}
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

// readReady drains readiness without parking a Go scheduler thread
func (p *Poller) readReady(fd uintptr) bool {
	p.waitN, p.waitErr = syscall.EpollWait(int(fd), p.events, 0)
	return p.waitN != 0 || p.waitErr != nil
}

// Wake unblocks a goroutine parked in Wait by writing one byte to the
// self-pipe. Safe to call concurrently from any goroutine. A no-op once Close
// has run
func (p *Poller) Wake() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	var b [1]byte
	_, err := syscall.Write(p.pipeW, b[:])
	// A full pipe (EAGAIN) means wake bytes are already pending, so Wait returns anyway
	if err == syscall.EAGAIN {
		return nil
	}
	return err
}

// Close releases the epoll instance and both ends of the self-pipe, returning
// the first error encountered. Idempotent. After it runs Add/Mod/Del return
// errPollerClosed and Wake is a no-op
func (p *Poller) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.native {
		nativePollers.Add(-1)
		p.native = false
	}
	var err error
	if p.file != nil {
		err = p.file.Close()
	} else {
		err = syscall.Close(p.epfd)
	}
	if e := syscall.Close(p.pipeR); e != nil && err == nil {
		err = e
	}
	if e := syscall.Close(p.pipeW); e != nil && err == nil {
		err = e
	}
	return err
}

// drainPipe empties the non-blocking self-pipe, stopping on a short read/EOF/error
// to avoid a trailing read that would only return EAGAIN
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

// fromEpoll maps epoll event bits to Event flags. EPOLLRDHUP and EPOLLHUP both
// collapse into PeerClosed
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

// DupConnFD duplicates c's underlying socket fd so the poller can watch it
// independently of the net.Conn: the caller may close c (returning its fd to the
// runtime) while the poller keeps using the copy. The fd is read via
// RawConn.Control to avoid racing the runtime, and duplicated with
// F_DUPFD_CLOEXEC so the copy is close-on-exec from creation with no window in
// which a fork/exec could leak it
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
		r1, _, e := syscall.Syscall(syscall.SYS_FCNTL, fd, fDupFdCloexec, 0)
		if e != 0 {
			dupErr = e
			return
		}
		dup = int(r1)
	}); err != nil {
		return 0, err
	}
	if dupErr != nil {
		return 0, dupErr
	}
	return dup, nil
}
