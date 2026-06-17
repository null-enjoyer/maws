//go:build linux

package epoll

import (
	"errors"
	"net"
	"syscall"
)

// errNotSyscallConn is a preallocated sentinel (per the project's hot-path
// rule: errors.New at call time costs an alloc) returned when a net.Conn does
// not expose its underlying fd.
var errNotSyscallConn = errors.New("epoll: net.Conn does not implement syscall.Conn")

// Poller wraps one epoll instance plus a self-pipe waker.
//
// WHY a self-pipe and not eventfd: the stdlib `syscall` package has no
// Eventfd on Linux (it lives only in golang.org/x/sys/unix, which this library
// must not depend on). A self-pipe is the classic, fully-portable equivalent:
// we register the read end in the epoll set, and another goroutine writes one
// byte to the write end to make EpollWait return. We could instead issue the
// raw SYS_EVENTFD2 via syscall.Syscall, but a pipe is simpler and avoids
// hand-rolling a syscall ABI.
//
// WHY level-triggered (never EPOLLET): on EPOLLIN the owning loop reads until
// EAGAIN, on EPOLLOUT it drains the queued write tail. Level-triggered is the
// simplest model that cannot drop a readiness edge, and it is exactly what the
// spike proved. Edge-triggered is a deliberate post-v1 opt-in.
//
// Concurrency contract: Wait is single-consumer — only the one loop goroutine
// that owns this Poller may call it, because Wait reuses the internal `events`
// buffer. Wake is the one method explicitly safe to call from any goroutine
// (it is just a write(2) to a different fd). Add/Mod/Del are plain EpollCtl
// syscalls and are themselves goroutine-safe at the kernel level, but the
// Engine still funnels them onto the owning loop (via Wake + a task queue) so
// it never mutates another loop's epoll set.
type Poller struct {
	epfd  int // epoll instance fd
	pipeR int // self-pipe read end, registered EPOLLIN in the set
	pipeW int // self-pipe write end, written by Wake

	// events is the reusable kernel-facing buffer for EpollWait. It is grown
	// to match len(into) on demand and then reused, so Wait performs no
	// per-call allocation (see Wait). Touched only by the Wait goroutine.
	events []syscall.EpollEvent

	// pipeBuf is a scratch buffer used solely to drain the self-pipe. Touched
	// only by the Wait goroutine.
	pipeBuf [64]byte
}

// New creates a Poller: an epoll instance (EPOLL_CLOEXEC so it does not leak
// across exec) plus a non-blocking, close-on-exec self-pipe whose read end is
// registered for EPOLLIN. On any failure it closes whatever it already opened
// so no fd leaks.
func New() (*Poller, error) {
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}

	// O_NONBLOCK so Wake never blocks even if the pipe buffer is full, and so
	// draining the pipe in Wait stops at EAGAIN. O_CLOEXEC so the pipe does not
	// leak across exec.
	var pipe [2]int
	if err := syscall.Pipe2(pipe[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		syscall.Close(epfd)
		return nil, err
	}

	p := &Poller{epfd: epfd, pipeR: pipe[0], pipeW: pipe[1]}

	// Register the read end. Level-triggered EPOLLIN: when a byte is written by
	// Wake, EpollWait returns and we drain + skip this fd.
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(pipe[0])}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, pipe[0], &ev); err != nil {
		syscall.Close(epfd)
		syscall.Close(pipe[0])
		syscall.Close(pipe[1])
		return nil, err
	}
	return p, nil
}

// Add registers fd with the poller for the given interest set (EPOLL_CTL_ADD).
//
// EPOLLRDHUP is always OR-ed in so the loop learns about a peer half-close even
// when it is not currently interested in reads — that lets the Engine drain the
// peer's final bytes (e.g. a WebSocket Close frame) before tearing the conn
// down, rather than dropping them. PeerClosed/Error in the requested set are
// ignored here because they are report-only conditions, not things epoll lets
// you subscribe to selectively.
func (p *Poller) Add(fd int, events Event) error {
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_ADD, fd, &ev)
}

// Mod changes the interest set for an already-registered fd (EPOLL_CTL_MOD).
//
// This is the EPOLLOUT toggle in practice: arm Writable when a write goes short
// and bytes are queued, then Mod it back off the instant the queue drains.
//
// WHY the disarm is mandatory — the EPOLLOUT-spin hazard: a connected socket is
// almost always writable, so a level-triggered EPOLLOUT that is left armed with
// nothing to write makes EpollWait return immediately every iteration and the
// loop burns 100% CPU. Keep EPOLLOUT armed only while a write is genuinely
// pending. (EPOLLIN does not have this problem: an empty socket is simply not
// readable.) EPOLLRDHUP is re-OR-ed so the half-close watch survives the Mod.
func (p *Poller) Mod(fd int, events Event) error {
	ev := syscall.EpollEvent{Events: toEpoll(events) | syscall.EPOLLRDHUP, Fd: int32(fd)}
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
}

// Del removes fd from the poller (EPOLL_CTL_DEL). The event argument is nil,
// which the kernel has accepted since Linux 2.6.9. Note that closing an fd also
// removes it from any epoll set automatically; call Del before close when the
// fd may be a dup whose other references keep the description (and thus the
// registration) alive.
func (p *Poller) Del(fd int) error {
	return syscall.EpollCtl(p.epfd, syscall.EPOLL_CTL_DEL, fd, nil)
}

// Wait blocks in EpollWait for up to timeoutMs (negative = block forever, 0 =
// poll and return immediately) and decodes the ready fds into the caller-owned
// `into` slice, returning the count of real (non-self-pipe) entries.
//
// No per-call allocation: the kernel-facing []syscall.EpollEvent is kept on the
// Poller and grown only when len(into) exceeds its capacity, then reused. After
// the first call with a given size, every subsequent Wait allocates nothing —
// it slices the existing buffer and writes results into `into`.
//
// The self-pipe fd is drained and skipped so a Wake never surfaces as a bogus
// readiness event; that is why the returned count can be 0 even though
// EpollWait reported activity (a pure wake).
//
// EINTR (the syscall was interrupted by a signal) is not an error here: Wait
// returns (0, nil) and the caller simply loops back into the next Wait.
func (p *Poller) Wait(into []Ready, timeoutMs int) (n int, err error) {
	if len(into) == 0 {
		// EpollWait requires maxevents >= 1; nothing the caller could receive.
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
			// A wake (or coalesced wakes). Drain it so it does not re-fire, and
			// do not surface it to the caller.
			p.drainPipe()
			continue
		}
		into[out] = Ready{FD: fd, Events: fromEpoll(e.Events)}
		out++
	}
	return out, nil
}

// Wake makes a blocked Wait return promptly by writing one byte to the
// self-pipe. It is safe to call from any goroutine.
//
// EAGAIN is ignored on purpose: it means the pipe buffer is already full, i.e.
// a wake is already pending and unconsumed, so the wake we wanted is guaranteed
// to happen anyway. Wakes coalesce — many Wake calls cost the loop a single
// drain.
func (p *Poller) Wake() error {
	var b [1]byte
	_, err := syscall.Write(p.pipeW, b[:])
	if err == syscall.EAGAIN {
		return nil
	}
	return err
}

// Close tears down the epoll instance and both ends of the self-pipe. It
// returns the first error encountered but still attempts every close so no fd
// leaks on a partial failure.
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

// drainPipe reads the self-pipe to empty. The pipe is non-blocking, so the
// loop terminates on EAGAIN (returned as a non-nil err) or on a 0/short read.
func (p *Poller) drainPipe() {
	for {
		n, err := syscall.Read(p.pipeR, p.pipeBuf[:])
		if err != nil || n <= 0 || n < len(p.pipeBuf) {
			return
		}
	}
}

// toEpoll translates the caller's interest set into raw EPOLL* request bits.
// Only Readable/Writable are subscribable; PeerClosed/Error are report-only and
// are added at the syscall boundary (EPOLLRDHUP in Add/Mod), never requested
// here.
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

// fromEpoll decodes the raw EPOLL* bits the kernel reports into an Event mask.
// EPOLLHUP folds into PeerClosed (a full hangup is also a peer-closed for our
// purposes); EPOLLERR folds into Error.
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

// DupConnFD extracts the underlying kernel fd from a net.Conn and dups it so
// the dup is owned by the Engine, detached from the Go runtime netpoller.
//
// The pattern (proven by the spike): reach the fd via SyscallConn().Control,
// syscall.Dup it (a new fd onto the SAME open file description), then set
// close-on-exec on the dup.
//
// WHY dup-then-close, and the OFD refcount: the dup and the original fd share
// one open file description (OFD). The caller MUST close the original net.Conn
// after this returns — that drops the runtime netpoller's reference, but the
// OFD (and thus the live socket) survives because the dup still references it.
// This hands the Engine sole ownership with no double-ownership of a single fd
// between the runtime poller and epoll.
//
// Do NOT call SetNonblock on the dup: net already put the description in
// non-blocking mode, and that mode is a property of the shared OFD, so the dup
// inherits it. Reads off the dup therefore return EAGAIN when drained, which is
// exactly what the level-triggered read-until-EAGAIN loop expects.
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
