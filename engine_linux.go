//go:build linux

package ws

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/null-enjoyer/maws/internal/epoll"
	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/proto"
)

// engine_linux.go is the event-driven runtime: an epoll multi-shard event loop
// that serves WebSocket connections with no goroutine per connection. The HTTP
// handler performs the handshake, hijacks the socket, dups its fd off the Go
// runtime netpoller (internal/epoll.DupConnFD), and hands the raw fd to a shard;
// from then on a single per-shard loop goroutine drives all I/O for its
// connections. Inbound bytes feed the push parser (internal/proto), which
// surfaces complete messages to Handler.Handle; the entire outbound path is the
// blocking Conn's write code unchanged, routed onto a per-conn write queue
// through a custom engine net.Conn (engineNetConn).
//
// Concurrency model. Each shard owns one epoll.Poller, one loop goroutine, an
// fd->*engineConn registry, and a task queue. The registry and parser are touched
// only by the loop goroutine (single-writer); cross-goroutine work (registering a
// conn, an application-initiated close) is marshaled onto the loop via the task
// queue + poller.Wake(). The one genuinely shared structure is the per-conn write
// queue, guarded by engineConn.wmu so application writes and the loop's EPOLLOUT
// drain coordinate.

// Engine errors. Preallocated sentinels (no per-call alloc on the hot teardown
// path) describing why a connection write failed or the engine rejected work.
var (
	// errEngineConnClosed is returned by engineNetConn.Write once the connection
	// has been torn down (its fd closed); the Conn's write path records it as the
	// sticky write error.
	errEngineConnClosed = errors.New("ws: engine connection closed")
	// errEngineNoRead is returned by engineNetConn.Read: the engine drives reads
	// through the parser, so the Conn's pull-mode read path is never used.
	errEngineNoRead = errors.New("ws: engine connection is not readable through Conn")
	// errEngineWriteFailed is the teardown cause when a queued write fails with a
	// non-transient syscall error.
	errEngineWriteFailed = errors.New("ws: engine write failed")
	// errEngineShutdown is the HandleClose cause when Engine.Close tears a
	// connection down during graceful shutdown.
	errEngineShutdown = errors.New("ws: engine shutting down")
	// errEngineDeadline is returned by engineNetConn's Set*Deadline methods (and
	// thus by Conn.SetReadDeadline/SetWriteDeadline under the Engine): the fd is
	// detached from the Go runtime netpoller, so it has no per-conn deadline.
	// Applications use an app-side idle timer plus CloseNow instead.
	errEngineDeadline = errors.New("ws: deadlines are not supported on the Engine; use an app-side idle timer + CloseNow")
	// errEngineSlowConsumer is the teardown cause when a connection's outbound
	// write queue grows past EngineOptions.WriteQueueLimit: the peer is not
	// draining fast enough and unbounded buffering would be an OOM vector.
	errEngineSlowConsumer = errors.New("ws: engine outbound queue exceeded WriteQueueLimit (slow consumer)")
)

// defaultWriteQueueLimitFloor is the floor for the per-connection outbound
// high-water mark when EngineOptions.WriteQueueLimit is 0. The actual default is
// max(MaxMessageSize, this), so a single in-flight message plus its trailing
// control frames never trips the slow-consumer guard — only a genuine backlog
// from a non-draining consumer does.
const defaultWriteQueueLimitFloor = 4 << 20

// engineReadBufSize is the per-shard read buffer (shared by every connection on
// the shard, since the loop is single-threaded). Single-frame uncompressed
// messages are delivered to Handle by aliasing this buffer, valid only for the
// synchronous, inline Handle call. It is per-shard, not per-connection, so its
// size is independent of the connection count. At 256 KiB one read drains a large
// burst of pipelined frames (the kernel coalesces a peer's small frames in its
// receive buffer) instead of looping per frame.
const engineReadBufSize = 256 << 10

// engineReadyCap is the per-shard EpollWait result capacity. The poller grows
// its kernel-facing buffer to match and then reuses it (no per-Wait alloc).
const engineReadyCap = 128

// Engine is the event-driven WebSocket runtime. Construct it with NewEngine and
// mount Engine.Handler() on an HTTP mux. It is safe for concurrent use.
type Engine struct {
	handler      Handler
	openHandler  OpenHandler  // non-nil if handler implements OpenHandler
	closeHandler CloseHandler // non-nil if handler implements CloseHandler
	upgrader     Upgrader
	readLimit    int64
	wqLimit      int // per-conn outbound high-water mark (backpressure)

	shards     []*shard
	nShards    int
	spinBudget int // adaptive busy-poll budget for the shard loop (0 = disabled)

	closed    atomic.Bool
	closeOnce sync.Once
}

// NewEngine builds an Engine with opts.Workers epoll shards (runtime.NumCPU()
// when 0), each with its own poller and loop goroutine. It returns an error if
// any shard's epoll instance cannot be created (e.g. epoll unsupported), closing
// any shards already started.
func NewEngine(h Handler, opts EngineOptions) (*Engine, error) {
	n := opts.Workers
	if n <= 0 {
		n = runtime.NumCPU()
	}
	if n < 1 {
		n = 1
	}
	wq := opts.WriteQueueLimit
	if wq <= 0 {
		// Default the backlog bound to max(MaxMessageSize, floor): a connection must
		// hold one full outbound message in flight without the slow-consumer guard
		// firing on a control frame queued behind it.
		wq = defaultWriteQueueLimitFloor
		if lim := opts.Upgrader.maxMessageSize(); lim > int64(wq) {
			wq = int(lim)
		}
	}
	// Resolve the adaptive busy-poll budget: 0 => default, negative => disabled.
	spin := opts.SpinBudget
	if spin == 0 {
		spin = defaultSpinBudget
	} else if spin < 0 {
		spin = 0
	}
	e := &Engine{
		handler:    h,
		upgrader:   opts.Upgrader,
		readLimit:  opts.Upgrader.maxMessageSize(),
		wqLimit:    wq,
		spinBudget: spin,
		nShards:    n,
	}
	if oh, ok := h.(OpenHandler); ok {
		e.openHandler = oh
	}
	if ch, ok := h.(CloseHandler); ok {
		e.closeHandler = ch
	}
	e.shards = make([]*shard, n)
	for i := 0; i < n; i++ {
		p, err := epoll.New()
		if err != nil {
			for j := 0; j < i; j++ {
				e.shards[j].stopNow()
			}
			return nil, err
		}
		e.shards[i] = newShard(e, p)
	}
	for _, s := range e.shards {
		go s.loop()
	}
	return e, nil
}

// Handler returns an http.Handler that performs the WebSocket handshake, hijacks
// the connection, dups its fd off the Go runtime netpoller, and registers it
// with a shard — then returns, releasing the HTTP goroutine. All subsequent I/O
// for the connection is driven by the shard's loop, not an HTTP goroutine.
func (e *Engine) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.closed.Load() {
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
		netConn, br, subprotocol, compressed, err := e.upgrader.handshake(w, r)
		if err != nil {
			return // handshake already wrote the HTTP error response.
		}
		if err := e.register(netConn, br, subprotocol, compressed); err != nil {
			// Registration failed (fd dup or epoll add): the socket is already
			// closed by register; nothing more to do.
			_ = err
		}
	})
}

// register dups the raw fd off the netpoller, captures any pipelined bytes,
// closes the original net.Conn, builds the engineConn + its *Conn wrapper, and
// hands it to its shard (fd%nShards) via the task queue. RemoteAddr/LocalAddr
// are captured before the original conn is closed.
func (e *Engine) register(netConn net.Conn, br *bufio.Reader, subprotocol string, compressed bool) error {
	raddr := netConn.RemoteAddr()
	laddr := netConn.LocalAddr()

	fd, err := epoll.DupConnFD(netConn)
	if err != nil {
		_ = netConn.Close()
		return err
	}

	// Capture pipelined bytes (frames the client sent right after the handshake,
	// already pulled into br) BEFORE closing the original conn. Copy them: br's
	// buffer is not retained past this call.
	var pipelined []byte
	if n := br.Buffered(); n > 0 {
		if b, perr := br.Peek(n); perr == nil {
			pipelined = append(pipelined, b...)
		}
	}

	// Close the original net.Conn: drops the runtime netpoller's reference. The
	// open file description (and thus the live socket, plus its receive buffer)
	// survives via the dup, now owned solely by the Engine.
	_ = netConn.Close()

	s := e.shards[fd%e.nShards]
	ec := &engineConn{
		fd:           fd,
		shard:        s,
		handler:      e.handler,
		openHandler:  e.openHandler,
		closeHandler: e.closeHandler,
		remoteAddr:   raddr,
		localAddr:    laddr,
		wqLimit:      e.wqLimit,
		parser: proto.NewParser(proto.Config{
			IsServer:     true,
			Deflate:      compressed,
			ReadLimit:    e.readLimit,
			FlateFactory: e.upgrader.FlateFactory,
		}),
	}
	enc := &engineNetConn{ec: ec}
	ec.conn = newConn(enc, nil, true, connOpts{
		subprotocol:     subprotocol,
		writeBufferSize: e.upgrader.WriteBufferSize,
		maxMessageSize:  e.readLimit,
		compression:     compressed,
		flateFactory:    e.upgrader.FlateFactory,
	})

	// Re-check shutdown after the handshake but before enqueuing the register task.
	// Engine.Close sets e.closed/s.stopping then waits for the loops to exit; a task
	// enqueued after the loop drained its final batch would never run, leaking the
	// dup'd fd. Closing the fd here avoids the leak in that race.
	if e.closed.Load() || s.stopping.Load() {
		_ = syscall.Close(fd)
		return errEngineShutdown
	}

	s.enqueue(func() { s.registerConn(ec, pipelined) })
	return nil
}

// Count returns the number of live connections across all shards (sharded
// atomic counters summed). A connection counts from registration until teardown.
func (e *Engine) Count() int {
	var total int64
	for _, s := range e.shards {
		total += atomic.LoadInt64(&s.count)
	}
	return int(total)
}

// Close gracefully shuts the Engine down: it stops accepting new connections,
// signals every shard loop to tear down its connections and exit, waits for the
// loops, then closes the pollers. It is idempotent and safe to call once.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.closed.Store(true)
		for _, s := range e.shards {
			s.stopping.Store(true)
			_ = s.poller.Wake()
		}
		for _, s := range e.shards {
			<-s.done
		}
		for _, s := range e.shards {
			_ = s.poller.Close()
		}
	})
	return nil
}

// shard is one epoll instance + loop goroutine owning a subset of connections.
type shard struct {
	e      *Engine
	poller *epoll.Poller

	// nShards is e.nShards cached for the hot fd->slot index math (fd / nShards).
	nShards int

	// conns indexes fd -> connection by the DENSE per-shard slot fd/nShards: a
	// shard owns exactly the fds where fd%nShards == its index, so fd/nShards is a
	// gap-free index into this slice (keeping it ~bytes-per-live-conn, not
	// ~max-fd). Owned by the loop goroutine ONLY (single writer); the slice grows
	// in registerConn and a torn-down slot is nil'd in teardown. Every lookup
	// bounds-checks and nil-checks for a stale/reused fd.
	conns []*engineConn

	// readBuf is the shared per-shard read buffer; ready is the reusable
	// EpollWait result slice. Both touched only by the loop goroutine.
	readBuf []byte
	ready   []epoll.Ready

	// task queue: closures to run on the loop goroutine, woken via poller.Wake.
	taskMu sync.Mutex
	tasks  []func()

	count    int64 // live conn count for this shard (atomic)
	stopping atomic.Bool
	done     chan struct{}
}

// newShard builds a shard around an already-created poller.
func newShard(e *Engine, p *epoll.Poller) *shard {
	return &shard{
		e:       e,
		poller:  p,
		nShards: e.nShards,
		conns:   make([]*engineConn, 0, 64),
		readBuf: make([]byte, engineReadBufSize),
		ready:   make([]epoll.Ready, engineReadyCap),
		done:    make(chan struct{}),
	}
}

// stopNow closes a shard's poller without ever having started its loop (used to
// unwind a partially-constructed Engine on NewEngine failure).
func (s *shard) stopNow() { _ = s.poller.Close() }

// setConn installs ec at its dense slot (ec.fd / nShards), growing the registry
// slice (geometric, so registration stays amortized O(1)) when the slot is past
// the current length. Loop-goroutine only (single writer).
func (s *shard) setConn(ec *engineConn) {
	idx := ec.fd / s.nShards
	if idx >= len(s.conns) {
		newLen := idx + 1
		if grown := 2 * len(s.conns); grown > newLen {
			newLen = grown
		}
		next := make([]*engineConn, newLen)
		copy(next, s.conns)
		s.conns = next
	}
	s.conns[idx] = ec
}

// connFor returns the connection registered at fd's dense slot, or nil if the
// slot is out of range or empty (a stale/reused/never-ours fd). Loop-goroutine
// only.
func (s *shard) connFor(fd int) *engineConn {
	idx := fd / s.nShards
	if idx < 0 || idx >= len(s.conns) {
		return nil
	}
	return s.conns[idx]
}

// enqueue schedules f to run on the loop goroutine and wakes the loop.
func (s *shard) enqueue(f func()) {
	s.taskMu.Lock()
	s.tasks = append(s.tasks, f)
	s.taskMu.Unlock()
	_ = s.poller.Wake()
}

// runTasks drains and runs all queued tasks on the loop goroutine.
func (s *shard) runTasks() {
	s.taskMu.Lock()
	if len(s.tasks) == 0 {
		s.taskMu.Unlock()
		return
	}
	tasks := s.tasks
	s.tasks = nil
	s.taskMu.Unlock()
	for _, f := range tasks {
		f()
	}
}

// defaultSpinBudget bounds the shard loop's busy-poll window: after waking from a
// park with work, the loop polls epoll non-blocking for up to this many iterations
// before parking again in a blocking epoll_wait(-1). It keeps the loop goroutine's
// P hot across a message's brief multi-segment arrival, eliminating the park →
// kernel-wake → P-reacquire scheduler round-trip a blocking park pays on every
// readiness transition.
//
// The window opens only on a park→work transition and counts down on every poll
// thereafter, so the loop always re-parks within budget polls and mid-window work
// cannot re-extend it. A wholly idle server parks immediately (no window opens), so
// 1M-idle-conn efficiency is intact; under sustained traffic this trades CPU for
// latency (a busy shard can hold a fraction of a core). Set EngineOptions.SpinBudget
// negative to disable it.
const defaultSpinBudget = 128

// Read-coalescing (onReadable spin-reread). A peer fragments a large message into
// many small frames the kernel delivers as a burst of TCP segments; level-triggered
// epoll otherwise fires per segment, so a 64 KiB echo pays many epoll_wait+dispatch
// round-trips. When a short read leaves a multi-frame message still mid-reassembly
// (Parser.InMessage), onReadable stays on the same fd and spin-rereads, pausing the
// core with procyield between EAGAINs so the next segment lands, gathering the whole
// message in one epoll wakeup. The gate is message-level: a small/complete
// single-frame message has InMessage()==false on its short read and returns
// immediately (zero spin, no clock read).
//
// Bounded-total guarantee (the security property). The work per onReadable is
// bounded independently of peer progress by caps that are never reset by an incoming
// byte, so a peer that dribbles bytes or interleaves pings to keep InMessage() true
// cannot re-arm a budget and monopolize the shard. Two paths, each bounded:
//
//   - Idle pauses (EAGAIN: procyield to let the next segment land). Capped by
//     coalesceSpinBudget total pauses and by the coalesceMaxNanos wall-clock deadline
//     (armed on the first coalescing step, checked on every pause). PAUSE latency is
//     microarch-dependent, so the pause count alone is not a portable bound but the
//     nanotime deadline is; the clock read is free here, amortized against the
//     procyield it gates. coalesceMaxNanos is generous (~1ms) because an honest
//     fragmented message coalesces over many procyield gaps and its wall-clock stretches
//     under load — a tighter deadline cut honest messages mid-coalesce.
//   - Progress reads (a short read mid-message or a full-buffer burst read: real
//     read+parse work, no procyield, so it cannot pin a core spinning). Capped by
//     coalesceReadBudget total reads AND the coalesceMaxNanos wall-clock deadline
//     (armed lazily on the first coalescing read): the read count alone is not a work
//     bound, since a peer flooding tiny frames packs tens of thousands of frames into
//     each full-buffer read, so the deadline is what caps the work and keeps the shard
//     fair. The honest fast path returns before either applies and reads no clock.
//
// Either way the call returns to the shard loop within the bound and the
// level-triggered fd is re-dispatched fairly on the next Wait. coalescePauseCycles is
// sized to roughly one inter-segment arrival gap.
const (
	coalesceSpinBudget  = 256       // hard cap on total idle (EAGAIN) pauses per onReadable (never reset by progress).
	coalesceReadBudget  = 1024      // hard cap on total progress reads per onReadable while coalescing (never reset).
	coalescePauseCycles = 512       // procyield cycles per idle pause (microarch-dependent, ~10µs on a modern x86).
	coalesceMaxNanos    = 1_000_000 // wall-clock cap (ns) on the coalescing paths (pause and progress) per onReadable — the portable hard bound (~1ms).
)

// loop is the shard's event loop: poll EpollWait (parked when idle, briefly
// busy-polling after a park delivers work — see EngineOptions.SpinBudget), drain
// the task queue, then dispatch each readiness event. It exits on graceful
// shutdown or a fatal poller error, tearing down all remaining connections first.
func (s *shard) loop() {
	defer close(s.done)
	budget := s.e.spinBudget
	spin := 0
	for {
		timeout := -1 // idle: park and hand this M's P back to the runtime.
		if spin > 0 {
			timeout = 0 // hot: non-blocking poll to catch a message's trailing segments.
		}
		n, err := s.poller.Wait(s.ready, timeout)
		if err != nil {
			s.runTasks()
			s.shutdownConns()
			return
		}
		s.runTasks()
		if s.stopping.Load() {
			s.shutdownConns()
			return
		}
		// Open a hot window ONLY on a park→work transition; once spinning, count the
		// window DOWN on every poll (work or empty) so it ALWAYS re-parks within
		// `budget` polls. Mid-window work does NOT re-extend it — that bounds the
		// busy-poll (a steady or adversarially-timed stream can't pin it at 100%).
		if timeout == 0 {
			spin--
		} else if n > 0 {
			spin = budget
		}
		for i := 0; i < n; i++ {
			s.handleReady(s.ready[i])
		}
	}
}

// registerConn (loop goroutine) inserts ec into the registry, arms it for reads,
// fires HandleOpen, then feeds any pipelined handshake bytes through the parser
// BEFORE the first epoll read. If the engine is shutting down it just closes the
// fd.
func (s *shard) registerConn(ec *engineConn, pipelined []byte) {
	if s.stopping.Load() {
		_ = syscall.Close(ec.fd)
		return
	}
	if err := s.poller.Add(ec.fd, epoll.Readable); err != nil {
		_ = syscall.Close(ec.fd)
		return
	}
	s.setConn(ec)
	atomic.AddInt64(&s.count, 1)
	// HandleOpen and the pipelined-bytes feed run application/parser code, so a
	// panic there must tear down only this connection, never unwind the shared shard
	// loop goroutine and strand every other connection on the shard.
	defer func() {
		if r := recover(); r != nil {
			s.teardown(ec, fmt.Errorf("ws: handler panic: %v", r))
		}
	}()
	if ec.openHandler != nil {
		ec.openHandler.HandleOpen(ec.conn)
	}
	if len(pipelined) > 0 {
		s.feed(ec, pipelined)
	}
}

// handleReady dispatches one decoded readiness event: it processes EPOLLOUT
// (write-queue drain) before EPOLLIN, and a readable/peer-closed/error fd is
// drained through the read path, which also observes EOF/errors and tears the
// connection down. Every lookup nil-checks for a stale/reused fd.
func (s *shard) handleReady(r epoll.Ready) {
	ec := s.connFor(r.FD)
	if ec == nil {
		return // stale/reused fd: already torn down, or never ours.
	}
	// Contain application panics. Handle/control replies (via the parser Sink) and
	// HandleClose (via teardown) run inline on this single shard loop goroutine; a
	// panic must tear down only this connection and let the loop survive. teardown is
	// CAS-guarded, so a panic from a HandleClose already in flight re-enters it
	// harmlessly (no double HandleClose).
	defer func() {
		if rec := recover(); rec != nil {
			s.teardown(ec, fmt.Errorf("ws: handler panic: %v", rec))
		}
	}()
	if r.Events&epoll.Writable != 0 {
		s.onWritable(ec)
		if ec.tornDown.Load() {
			return
		}
	}
	if r.Events&(epoll.Readable|epoll.PeerClosed|epoll.Error) != 0 {
		s.onReadable(ec)
	}
}

// onReadable (loop goroutine) reads the socket until EAGAIN. While active it
// feeds bytes to the parser; once the connection is lingering (its close frame
// already sent) it discards reads, waiting for the peer's FIN. EOF or a fatal
// read error tears the connection down.
func (s *shard) onReadable(ec *engineConn) {
	// Read-coalescing bounds (see the const block for the security argument). pauses
	// and reads count the total idle (EAGAIN) pauses and progress reads this onReadable
	// call spends — neither reset by read progress — and deadline caps the total
	// coalescing wall-clock across BOTH the procyield-pause and progress-read paths.
	// deadline is armed lazily on the first coalescing step, so the honest
	// small/complete-message fast path still reads no clock.
	pauses, reads := 0, 0
	var deadline int64
	for {
		n, err := syscall.Read(ec.fd, s.readBuf)
		if err != nil {
			switch err {
			case syscall.EAGAIN:
				// Socket momentarily drained. If a large message is still mid-reassembly
				// its trailing TCP segments are in flight; procyield and retry to coalesce
				// them into this wakeup instead of paying a per-segment epoll round-trip.
				// Never engages while lingering or for a small/complete message. Bounded by
				// the total-pause budget and the wall-clock deadline checked on every pause.
				if ec.lingering || !ec.parser.InMessage() {
					return // socket drained; nothing to coalesce.
				}
				if pauses >= coalesceSpinBudget {
					return
				}
				if deadline == 0 {
					deadline = nanotime() + coalesceMaxNanos
				}
				if nanotime() >= deadline {
					return // re-park; the fd re-fires (level-triggered) and is re-dispatched fairly.
				}
				pauses++
				procyield(coalescePauseCycles)
				continue
			case syscall.EINTR:
				continue
			default:
				s.teardown(ec, err)
				return
			}
		}
		if n == 0 {
			// Clean EOF: the peer closed (or, when lingering, finished its close
			// handshake). If lingering with a still-unsent close frame queued, make one
			// best-effort attempt to flush it so the close is not dropped, then tear down.
			if ec.lingering {
				s.drainQueued(ec)
			}
			s.teardown(ec, io.EOF)
			return
		}
		if ec.lingering {
			continue // draining toward the peer's FIN; discard.
		}
		s.feed(ec, s.readBuf[:n])
		if ec.tornDown.Load() {
			return
		}
		if n < len(s.readBuf) && !ec.parser.InMessage() {
			// Short read and no message mid-reassembly: the receive buffer is fully
			// drained and the confirming read would just return EAGAIN — skip it (epoll
			// is level-triggered, so any later bytes re-fire on the next EpollWait). The
			// honest small/complete-message fast path: no clock read, no coalescing.
			return
		}
		// Still draining: a large message mid-reassembly, or a full-buffer read greedily
		// draining a burst in one wakeup. Real read+parse work (no procyield), bounded by
		// the total progress-read budget AND the wall-clock deadline below: a read-count
		// cap alone is not a work bound, because a peer flooding tiny frames packs tens of
		// thousands of frames into each full-buffer read, so coalesceReadBudget reads could
		// process millions of frames and monopolize the shard. The deadline caps that.
		reads++
		if reads >= coalesceReadBudget {
			return
		}
		if deadline == 0 {
			deadline = nanotime() + coalesceMaxNanos
		}
		if nanotime() >= deadline {
			return // re-park; the fd re-fires (level-triggered) and is re-dispatched fairly.
		}
		// If feed entered the lingering state, subsequent iterations discard.
	}
}

// feed drives the parser over one chunk and handles a terminal parse result.
func (s *shard) feed(ec *engineConn, buf []byte) {
	if _, err := ec.parser.Parse(buf, ec); err != nil {
		s.handleParseErr(ec, err)
	}
}

// handleParseErr completes teardown for a terminal Parse error. A clean peer
// close is echoed with the peer's code; a self-detected protocol violation is
// failed with its carried status; both then linger until the peer's FIN so the
// close frame is delivered over a clean FIN rather than racing an RST. Any other
// error (a Handler error, or a transport write failure surfaced by a sink reply)
// tears down immediately with no close frame.
func (s *shard) handleParseErr(ec *engineConn, err error) {
	var ce *proto.CloseError
	var pe *proto.ProtocolError
	switch {
	case errors.As(err, &ce):
		ec.closeCause = &closeError{code: StatusCode(ce.Code), reason: ce.Reason}
		if werr := ec.conn.Close(StatusCode(ce.Code), ""); werr != nil && werr != errCloseSent {
			s.teardown(ec, ec.closeCause)
			return
		}
		s.linger(ec)
	case errors.As(err, &pe):
		ec.closeCause = &protocolError{msg: pe.Reason}
		if werr := ec.conn.Close(StatusCode(pe.Status), ""); werr != nil && werr != errCloseSent {
			s.teardown(ec, ec.closeCause)
			return
		}
		s.linger(ec)
	case errors.Is(err, errCloseSent):
		// The application already sent a Close frame, so a later control reply (an
		// auto-pong or the close echo) is refused with errCloseSent through the Sink.
		// Benign: the connection is already closing. Linger and wait for the peer's
		// FIN rather than tearing down with a transport-failure cause.
		s.linger(ec)
	default:
		// Handler error or a failed sink reply: the transport is going away.
		s.teardown(ec, err)
	}
}

// linger marks a connection as having sent its close frame: the loop keeps it
// registered for reads, discards further inbound bytes, and tears it down when
// the peer's FIN arrives (so our close is delivered over a clean FIN). The
// client always closes after reading our close, so the FIN is prompt; a hung
// peer is reaped by Engine.Close.
func (s *shard) linger(ec *engineConn) {
	if ec.tornDown.Load() {
		return
	}
	ec.lingering = true
}

// onWritable (loop goroutine) drains the per-conn write queue on an EPOLLOUT
// event and disarms EPOLLOUT the instant the queue empties (the critical
// anti-spin discipline). A fatal write error tears the connection down (after
// releasing wmu, since teardown also takes it).
func (s *shard) onWritable(ec *engineConn) {
	ec.wmu.Lock()
	var failed error
	if !ec.closed {
		for ec.woff < len(ec.wq) {
			n, err := writeOnce(ec.fd, ec.wq[ec.woff:])
			if err != nil {
				if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
					break // still not fully writable; keep EPOLLOUT armed.
				}
				failed = err
				break
			}
			if n <= 0 {
				break
			}
			ec.woff += n
		}
		if failed == nil && ec.woff >= len(ec.wq) {
			ec.wq = ec.wq[:0]
			ec.woff = 0
			if ec.epolloutArmed {
				ec.epolloutArmed = false
				_ = s.poller.Mod(ec.fd, epoll.Readable)
			}
		}
	}
	ec.wmu.Unlock()
	if failed != nil {
		s.teardown(ec, errEngineWriteFailed)
	}
}

// teardown (loop goroutine) tears a connection down exactly once: remove it from
// the registry, detach the fd from epoll, close the fd (all under wmu so an
// in-flight engineNetConn.Write sees `closed` and never touches a closed/reused
// fd), decrement the live count, and fire HandleClose. ec.closeCause (set by the
// parse-error path) is preferred over the transport-level cause so the
// application sees the WebSocket close code.
func (s *shard) teardown(ec *engineConn, cause error) {
	if !ec.tornDown.CompareAndSwap(false, true) {
		return
	}
	if idx := ec.fd / s.nShards; idx >= 0 && idx < len(s.conns) {
		s.conns[idx] = nil
	}
	ec.wmu.Lock()
	ec.closed = true
	_ = s.poller.Del(ec.fd)
	_ = syscall.Close(ec.fd)
	ec.wmu.Unlock()
	atomic.AddInt64(&s.count, -1)
	if ec.closeHandler != nil {
		if ec.closeCause != nil {
			cause = ec.closeCause
		}
		ec.closeHandler.HandleClose(ec.conn, cause)
	}
}

// shutdownConns tears down every connection the shard still owns (graceful
// engine shutdown). teardown deletes from the map during iteration, which Go
// permits.
func (s *shard) shutdownConns() {
	for _, ec := range s.conns {
		if ec == nil {
			continue
		}
		s.teardown(ec, errEngineShutdown)
	}
}

// engineConn is the per-connection engine state. The parser, registry slot, and
// lingering/closeCause fields are loop-owned; the write-queue fields are guarded
// by wmu; tornDown/closed coordinate teardown across goroutines.
type engineConn struct {
	fd    int
	shard *shard
	conn  *Conn
	// parser is loop-owned (single-goroutine push parse).
	parser *proto.Parser

	// Resolved handlers cached at registration so the per-message dispatch and
	// the open/close callbacks reach the application directly (ec.handler.Handle)
	// instead of chasing ec.shard.e.* pointer hops on every event. openHandler /
	// closeHandler are nil when the Handler does not implement that interface.
	handler      Handler
	openHandler  OpenHandler
	closeHandler CloseHandler

	remoteAddr net.Addr
	localAddr  net.Addr

	// --- loop-owned lifecycle ---
	lingering  bool  // close frame sent; draining toward the peer's FIN.
	closeCause error // preferred HandleClose cause (the WebSocket close error).
	tornDown   atomic.Bool

	// --- write queue, guarded by wmu ---
	wmu           sync.Mutex
	wq            []byte // queued outbound bytes (unwritten tail starts at woff).
	woff          int    // bytes of wq already written.
	epolloutArmed bool   // EPOLLOUT is currently armed for this fd.
	closed        bool   // fd has been (or is being) closed; no more writes.

	// wqLimit is the per-conn outbound high-water mark: if a Write arrives while the
	// unsent backlog (len(wq)-woff) already exceeds this, the connection is torn down
	// as a slow consumer instead of buffering without bound. A single message is
	// always allowed to queue (capped by MaxMessageSize), so queue depth is bounded by
	// wqLimit + one message. 0 disables the bound.
	wqLimit int
}

// Message (proto.Sink) delivers one complete inbound data message to the
// application Handler. data aliases the shard read buffer / reassembly buffer and
// is valid only for this synchronous, inline call.
func (ec *engineConn) Message(typ proto.MessageType, data []byte) error {
	var mt MessageType
	switch typ {
	case proto.Text:
		mt = Text
	case proto.Binary:
		mt = Binary
	default:
		// The parser only ever surfaces Text/Binary. An unknown value is an internal
		// invariant violation; fail loud rather than mis-deliver a future opcode.
		return fmt.Errorf("ws: internal error: unknown proto message type %d", typ)
	}
	return ec.handler.Handle(ec.conn, mt, data)
}

// Control (proto.Sink) replies to a ping with a pong echoing the payload (routed
// through the unchanged blocking write path); a pong is ignored.
func (ec *engineConn) Control(op proto.Opcode, data []byte) error {
	if op == proto.Ping {
		return ec.conn.writeControl(frame.OpPong, data)
	}
	return nil // pong: ignored.
}

// engineNetConn is the custom net.Conn the engine hands to newConn so the entire
// blocking write path is reused unchanged: its Write copies (or inline-writes)
// framed bytes into the per-conn write queue, arming EPOLLOUT on backpressure.
// Its Read is never used (the parser drives reads).
type engineNetConn struct {
	ec *engineConn
}

// Write enqueues framed bytes for transmission. With an empty queue it attempts
// one non-blocking syscall.Write of p directly (no copy on the common
// fully-flushed path) and queues only the unwritten tail, arming EPOLLOUT. With a
// non-empty queue it appends to preserve ordering; the loop drains on EPOLLOUT.
// It always reports len(p) written (the bytes are owned by the engine now) unless
// the connection is closed or the socket reports a fatal error.
//
// Backpressure: if a write arrives while the unsent backlog already exceeds the
// per-conn high-water mark (ec.wqLimit), the connection is scheduled for teardown
// as a slow consumer and Write returns errEngineSlowConsumer instead of buffering
// without bound. A single message is always allowed to queue (capped by
// MaxMessageSize), so a legitimate large message is never dropped.
func (w *engineNetConn) Write(p []byte) (int, error) {
	ec := w.ec
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	total := len(p)
	tail := p
	if len(ec.wq) == ec.woff {
		// Queue empty (woff==len): try to write p inline with no copy.
		n, err := writeOnce(ec.fd, p)
		if err != nil && err != syscall.EAGAIN && err != syscall.EWOULDBLOCK {
			return 0, err
		}
		if n < 0 {
			n = 0
		}
		if n >= total {
			return total, nil // fully written; no copy, no EPOLLOUT.
		}
		// Partial/EAGAIN: the remaining tail is queued below.
		ec.wq = ec.wq[:0]
		ec.woff = 0
		tail = p[n:]
	}
	// Bound the per-conn outbound queue. A fast producer to a slow/stalled consumer
	// would otherwise grow ec.wq without limit (an OOM vector). The bound is on the
	// pre-existing backlog (bytes unsent from earlier writes), not this single write:
	// one message is capped by MaxMessageSize, so a large message echoed into an empty
	// queue is never dropped. When the backlog already exceeds the mark, tear the
	// connection down on the loop goroutine rather than appending.
	if ec.wqLimit > 0 && len(ec.wq)-ec.woff > ec.wqLimit {
		s := ec.shard
		s.enqueue(func() { s.teardown(ec, errEngineSlowConsumer) })
		return 0, errEngineSlowConsumer
	}
	ec.wq = append(ec.wq, tail...)
	ec.armEpolloutLocked()
	return total, nil
}

// writeFrame enqueues a framed message given as two source buffers (header then
// payload), the scatter-gather twin of Write. It mirrors Write exactly — same wmu
// discipline, same backpressure on the pre-existing backlog, same
// EPOLLOUT-on-short-write, same closed/lingering behavior — but emits
// [header][payload] via writevOnce instead of one coalesced buffer, so a large
// server echo skips the reassembly→framing payload copy and the per-message framing
// allocation. On a partial/EAGAIN write it queues only the unsent tail (copied, not
// referenced, since the caller's reassembly buffer is reused by the next message).
func (w *engineNetConn) writeFrame(header, payload []byte) (int, error) {
	ec := w.ec
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	total := len(header) + len(payload)
	// hoff/poff mark the start of the unsent tail within header/payload. They stay
	// 0 (queue the whole frame) unless an inline scatter-gather attempt on an empty
	// queue partially writes, in which case exactly one of them advances.
	hoff, poff := 0, 0
	if len(ec.wq) == ec.woff {
		// Queue empty: try to write [header][payload] inline in one writev, no copy.
		n, err := writevOnce(ec.fd, header, payload)
		if err != nil && err != syscall.EAGAIN && err != syscall.EWOULDBLOCK {
			return 0, err
		}
		if n < 0 {
			n = 0
		}
		if n >= total {
			return total, nil // fully written; no copy, no EPOLLOUT.
		}
		// Partial/EAGAIN: the remaining tail is queued below.
		ec.wq = ec.wq[:0]
		ec.woff = 0
		if n < len(header) {
			hoff = n // header cut short: queue header[n:] then the whole payload.
		} else {
			poff = n - len(header) // header fully sent: queue payload[n-len(header):].
			hoff = len(header)
		}
	}
	// Bound the per-conn outbound queue on the pre-existing backlog only, identical to
	// Write. A partial inline write above reset the backlog to 0, so this check only
	// ever fires on the non-empty-queue append.
	if ec.wqLimit > 0 && len(ec.wq)-ec.woff > ec.wqLimit {
		s := ec.shard
		s.enqueue(func() { s.teardown(ec, errEngineSlowConsumer) })
		return 0, errEngineSlowConsumer
	}
	ec.wq = append(ec.wq, header[hoff:]...)
	ec.wq = append(ec.wq, payload[poff:]...)
	ec.armEpolloutLocked()
	return total, nil
}

// armEpolloutLocked arms EPOLLOUT for the fd if not already armed. epoll_ctl is
// thread-safe, so this is safe to call from an application write goroutine; the
// closed-check + wmu guard it against a concurrent teardown. Callers hold wmu.
func (ec *engineConn) armEpolloutLocked() {
	if ec.epolloutArmed || ec.closed {
		return
	}
	ec.epolloutArmed = true
	_ = ec.shard.poller.Mod(ec.fd, epoll.Readable|epoll.Writable)
}

// Read is never called: the engine drives reads through the parser.
func (w *engineNetConn) Read(p []byte) (int, error) { return 0, errEngineNoRead }

// Close requests teardown on the owning loop goroutine (so the registry stays
// single-writer). Used when the application calls Conn.CloseNow.
func (w *engineNetConn) Close() error {
	ec := w.ec
	if ec.tornDown.Load() {
		return nil
	}
	s := ec.shard
	s.enqueue(func() { s.teardown(ec, io.EOF) })
	return nil
}

// LocalAddr / RemoteAddr return the addresses captured at registration.
func (w *engineNetConn) LocalAddr() net.Addr  { return w.ec.localAddr }
func (w *engineNetConn) RemoteAddr() net.Addr { return w.ec.remoteAddr }

// SetDeadline / SetReadDeadline / SetWriteDeadline fail loud with
// errEngineDeadline: the fd is detached from the Go runtime netpoller, so the
// Engine has no per-conn deadline mechanism. Returning an error (not a silent
// no-op) means an application relying on a deadline learns it is inert under the
// Engine instead of silently never timing out. Use an app-side idle timer plus
// CloseNow.
func (w *engineNetConn) SetDeadline(t time.Time) error      { return errEngineDeadline }
func (w *engineNetConn) SetReadDeadline(t time.Time) error  { return errEngineDeadline }
func (w *engineNetConn) SetWriteDeadline(t time.Time) error { return errEngineDeadline }

// drainQueued (loop goroutine) makes one best-effort, non-blocking pass to flush
// a connection's queued outbound bytes — used before an EOF teardown while
// lingering so a queued close frame is delivered over the peer's half-close rather
// than dropped when the fd is closed. Errors (including EAGAIN) end the pass. It
// runs under wmu (teardown also takes it), so it never races a concurrent Write.
func (s *shard) drainQueued(ec *engineConn) {
	ec.wmu.Lock()
	for !ec.closed && ec.woff < len(ec.wq) {
		n, err := writeOnce(ec.fd, ec.wq[ec.woff:])
		if n > 0 {
			ec.woff += n
		}
		if err != nil || n <= 0 {
			break
		}
	}
	ec.wmu.Unlock()
}

// writeOnce performs a single non-blocking write, retrying only on EINTR. It
// returns the bytes written and any non-EINTR error (EAGAIN included).
func writeOnce(fd int, p []byte) (int, error) {
	for {
		n, err := syscall.Write(fd, p)
		if err == syscall.EINTR {
			continue
		}
		return n, err
	}
}

// writevOnce performs a single non-blocking scatter-gather write of [h][p] in one
// SYS_WRITEV syscall, so a server data frame goes out as one transport write with no
// heap buffer coalescing the header in front of the payload. It returns the total
// bytes written and any non-EINTR error (EAGAIN included), exactly like writeOnce,
// so the caller's partial-write/tail-queue logic is identical.
//
// iov is a stack [2]syscall.Iovec (no allocation). The empty-payload guard keeps
// cnt=1 and never takes &p[0] when len(p)==0. The iov entries hold raw pointers the
// GC cannot trace, so runtime.KeepAlive roots both backing arrays across the syscall
// (a moving/collecting GC must not pull them out from under the kernel).
func writevOnce(fd int, h, p []byte) (int, error) {
	var iov [2]syscall.Iovec
	iov[0].Base = &h[0]
	iov[0].SetLen(len(h))
	cnt := uintptr(1)
	if len(p) > 0 {
		iov[1].Base = &p[0]
		iov[1].SetLen(len(p))
		cnt = 2
	}
	for {
		r1, _, e := syscall.Syscall(syscall.SYS_WRITEV, uintptr(fd), uintptr(unsafe.Pointer(&iov[0])), cnt)
		runtime.KeepAlive(h)
		runtime.KeepAlive(p)
		if e == syscall.EINTR {
			continue
		}
		if e != 0 {
			return int(r1), e
		}
		return int(r1), nil
	}
}
