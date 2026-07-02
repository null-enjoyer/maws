//go:build linux

package maws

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

var (
	// errEngineConnClosed is returned by writes to a connection whose
	// transport has already been closed.
	errEngineConnClosed = errors.New("ws: engine connection closed")
	// errEngineNoRead is returned by the synthetic net.Conn's Read: the
	// engine drives reads itself via epoll, so Conn never reads directly.
	errEngineNoRead = errors.New("ws: engine connection is not readable through Conn")
	// errEngineWriteFailed is the teardown cause for an unrecoverable write
	// error observed while draining the outbound queue.
	errEngineWriteFailed = errors.New("ws: engine write failed")
	// errEngineShutdown is the teardown cause used when the engine is closing.
	errEngineShutdown = errors.New("ws: engine shutting down")
	// errEngineDeadline is returned by the deadline setters, which are
	// unsupported on the engine's edge-triggered, shared-loop model.
	errEngineDeadline = errors.New("ws: deadlines are not supported on the Engine; use an app-side idle timer + CloseNow")
	// errEngineSlowConsumer is the teardown cause for a connection whose
	// outbound backlog grew past WriteQueueLimit.
	errEngineSlowConsumer = errors.New("ws: engine outbound queue exceeded WriteQueueLimit (slow consumer)")
)

// defaultWriteQueueLimitFloor is the minimum per-connection outbound backlog
// allowed when WriteQueueLimit is left unset.
const defaultWriteQueueLimitFloor = 4 << 20

// engineReadBufSize is the size of each shard's reusable read scratch buffer.
//
// At 2 MiB a single syscall.Read can deliver an entire ≤~1 MiB WebSocket frame
// in one fed slice, which lets the parser take its zero-copy aliasing path (see
// internal/proto/parser.go) instead of copy-and-coalescing a frame split across
// reads. The buffer is per-shard and loop-owned (one per event-loop goroutine,
// reused across every connection on that shard), so it is independent of the
// connection count: 32 shards × 2 MiB ≈ 64 MiB of resident scratch total.
const engineReadBufSize = 2 << 20

// engineReadyCap is the capacity of each shard's epoll ready-event buffer, i.e.
// the maximum number of ready FDs reaped per Wait call.
const engineReadyCap = 128

// Engine is the Linux epoll-based reactor. It multiplexes all WebSocket
// connections across a fixed set of shards, each owning one epoll instance and
// a single event-loop goroutine. Reads, parsing, handler dispatch and writes
// for a given connection all run on that connection's shard loop, so a Handler
// never needs its own locking for per-connection state.
type Engine struct {
	handler      Handler      // required per-message callback
	openHandler  OpenHandler  // optional open callback (nil if unimplemented)
	closeHandler CloseHandler // optional close callback (nil if unimplemented)
	upgrader     Upgrader     // handshake configuration
	readLimit    int64        // max message size applied to each parser
	wqLimit      int          // per-connection outbound backlog cap in bytes

	shards     []*shard // event-loop shards, indexed by fd % nShards
	nShards    int      // number of shards
	spinBudget int      // post-activity zero-timeout poll cycles before parking

	closed    atomic.Bool // set once Close begins; rejects new handshakes
	closeOnce sync.Once   // guards the shutdown sequence
}

// NewEngine constructs an Engine, creates and starts opts.Workers shards (one
// epoll instance and loop goroutine each), and returns it ready to accept
// connections via Handler. If any shard's epoll instance cannot be created the
// already-created shards are torn down and the error is returned.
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
		// Default the backlog cap to the floor, but never below the largest
		// single message we may need to queue.
		wq = defaultWriteQueueLimitFloor
		if lim := opts.Upgrader.maxMessageSize(); lim > int64(wq) {
			wq = int(lim)
		}
	}
	spin := opts.SpinBudget
	// Zero means "use the default"; a negative value is the explicit opt-out
	// that disables spinning (budget 0).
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
	// Detect the optional handler interfaces once at construction.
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
			// Roll back the shards already created before failing.
			for j := 0; j < i; j++ {
				e.shards[j].stopNow()
			}
			return nil, err
		}
		e.shards[i] = newShard(e, p)
	}
	// Start loops only after every shard exists, so a mid-construction
	// failure never leaves orphaned goroutines running.
	for _, s := range e.shards {
		go s.loop()
	}
	return e, nil
}

// Handler returns an http.Handler that performs the WebSocket handshake and
// hands the resulting socket to the engine. After a successful upgrade the HTTP
// goroutine returns immediately; the connection is thereafter driven entirely
// by its shard loop.
func (e *Engine) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.closed.Load() {
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
		netConn, br, subprotocol, compressed, err := e.upgrader.handshake(w, r)
		if err != nil {
			return
		}
		// register's error is best-effort here: it has already closed the
		// fd on failure and there is no HTTP response left to write.
		if err := e.register(netConn, br, subprotocol, compressed); err != nil {
			_ = err
		}
	})
}

// register takes ownership of an upgraded connection: it dups the underlying
// file descriptor, captures any bytes the bufio.Reader buffered past the
// handshake, builds the engineConn/Conn pair, and schedules registration on the
// owning shard. The original net.Conn is closed once its fd has been duped.
func (e *Engine) register(netConn net.Conn, br *bufio.Reader, subprotocol string, compressed bool) error {
	// Capture addresses before closing netConn, since the dup'd fd carries
	// no addressing of its own.
	raddr := netConn.RemoteAddr()
	laddr := netConn.LocalAddr()

	// Dup the fd so the engine owns a lifetime independent of netConn, which
	// is closed immediately below.
	fd, err := epoll.DupConnFD(netConn)
	if err != nil {
		_ = netConn.Close()
		return err
	}

	// The handshake reader may have already buffered the start of the first
	// frame(s); copy it out so those bytes are replayed into the parser after
	// registration rather than lost when netConn is closed.
	var pipelined []byte
	if n := br.Buffered(); n > 0 {
		if b, perr := br.Peek(n); perr == nil {
			pipelined = append(pipelined, b...)
		}
	}

	_ = netConn.Close()

	// Pin the connection to a shard by fd; all of its I/O runs on that loop.
	// The parser and the public Conn wrapper are NOT built here: both are
	// created lazily on the shard loop (ensureParser, connOf), so a connection
	// that never receives a byte and never dispatches a callback never pays
	// either allocation. Only the two negotiated per-conn inputs are stored;
	// everything else they need is engine-level.
	s := e.shards[fd%e.nShards]
	ec := &engineConn{
		fd:          fd,
		shard:       s,
		remoteAddr:  raddr,
		localAddr:   laddr,
		subprotocol: subprotocol,
		deflate:     compressed,
	}

	// Re-check shutdown after building state: if the engine or shard began
	// closing meanwhile, drop the fd rather than enqueue onto a dying loop.
	if e.closed.Load() || s.stopping.Load() {
		_ = syscall.Close(fd)
		return errEngineShutdown
	}

	// Hand off to the shard loop; registration (epoll Add, open callback,
	// pipelined replay) must run on that goroutine.
	s.enqueue(func() { s.registerConn(ec, pipelined) })
	return nil
}

// Count returns the total number of live connections across all shards. The
// per-shard counters are read atomically, so the result is an instantaneous
// approximation under concurrent registration and teardown.
func (e *Engine) Count() int {
	var total int64
	for _, s := range e.shards {
		total += atomic.LoadInt64(&s.count)
	}
	return int(total)
}

// Close shuts the engine down: it stops admitting handshakes, signals every
// shard to stop and wakes each loop, waits for all loops to exit (after they
// tear down their remaining connections), then closes the epoll instances. It
// is safe to call multiple times.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.closed.Store(true)
		// Signal stop and wake every loop first so they all begin draining
		// in parallel.
		for _, s := range e.shards {
			s.stopping.Store(true)
			_ = s.poller.Wake()
		}
		// Then wait for each loop to finish tearing down its connections.
		for _, s := range e.shards {
			<-s.done
		}
		// Only close the epoll fds once no loop can touch them again.
		for _, s := range e.shards {
			_ = s.poller.Close()
		}
	})
	return nil
}

// shard is one independent reactor: an epoll instance plus the single
// goroutine (loop) that services it. Every field except the synchronized ones
// noted below is owned by that goroutine and must not be touched from elsewhere.
type shard struct {
	e      *Engine       // back-reference to the owning engine
	poller *epoll.Poller // this shard's epoll instance

	nShards int // copy of Engine.nShards, used to map fd -> conns index

	conns []*engineConn // live connections, indexed by fd/nShards (loop-owned)

	readBuf []byte        // reusable read buffer (loop-owned)
	ready   []epoll.Ready // reusable epoll ready-event buffer (loop-owned)

	taskMu sync.Mutex // guards tasks
	tasks  []func()   // cross-goroutine work to run on the loop

	count    int64         // live connection count (atomic; summed by Count)
	stopping atomic.Bool   // set to request loop shutdown
	done     chan struct{} // closed by loop on exit
}

// newShard allocates a shard bound to poller p with preallocated buffers.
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

// stopNow closes the shard's epoll instance immediately, used to unwind shards
// during a failed NewEngine before their loops have started.
func (s *shard) stopNow() { _ = s.poller.Close() }

// setConn records ec in the conns slice at its fd-derived index, growing the
// slice (doubling, or to the exact index if larger) as needed. Loop-only.
func (s *shard) setConn(ec *engineConn) {
	// Connections are sharded by fd%nShards, so fd/nShards is a dense,
	// per-shard index into conns.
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

// connFor returns the connection registered for fd, or nil if none. Loop-only.
func (s *shard) connFor(fd int) *engineConn {
	idx := fd / s.nShards
	if idx < 0 || idx >= len(s.conns) {
		return nil
	}
	return s.conns[idx]
}

// enqueue queues f to run on the shard loop and wakes the loop so it is
// executed promptly. Safe to call from any goroutine.
func (s *shard) enqueue(f func()) {
	s.taskMu.Lock()
	s.tasks = append(s.tasks, f)
	s.taskMu.Unlock()
	_ = s.poller.Wake()
}

// runTasks drains and executes the queued cross-goroutine tasks. Loop-only.
func (s *shard) runTasks() {
	s.taskMu.Lock()
	if len(s.tasks) == 0 {
		s.taskMu.Unlock()
		return
	}
	// Detach the slice under the lock and run the callbacks unlocked, so a
	// task may enqueue more work without deadlocking.
	tasks := s.tasks
	s.tasks = nil
	s.taskMu.Unlock()
	for _, f := range tasks {
		f()
	}
}

// defaultSpinBudget is the SpinBudget used when EngineOptions leaves it unset.
const defaultSpinBudget = 128

// Tunables for the read-drain loop in onReadable. They bound how long a single
// connection may keep reading available data before the loop moves on,
// preventing one busy connection from starving the rest of the shard.
const (
	coalesceReadBudget = 1024      // max successful reads per onReadable call
	coalesceMaxNanos   = 1_000_000 // wall-clock cap per onReadable call (1ms)
)

// loop is the shard's event-loop goroutine. It waits for epoll readiness, runs
// queued tasks, and dispatches I/O for ready connections until a poller error
// or a stop request, after which it tears down its connections and exits
// (closing done). It uses an adaptive spin: after activity it polls with a zero
// timeout for up to spinBudget cycles to catch back-to-back events without the
// latency of blocking, then falls back to a blocking wait.
func (s *shard) loop() {
	defer close(s.done)
	budget := s.e.spinBudget
	spin := 0
	for {
		// While we still have spin credit, poll without blocking; otherwise
		// block until something is ready or Wake is called.
		timeout := -1
		if spin > 0 {
			timeout = 0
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
		// A non-blocking poll spends one credit; any activity on a blocking
		// poll refills the budget to keep the loop hot during bursts.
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

// registerConn admits a connection to the shard: it adds the fd to epoll
// (readable-only initially), records it, fires the open handler, and replays
// any bytes pipelined past the handshake. It runs on the shard loop. A panic in
// the open handler or initial parse is converted into a teardown.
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
	defer func() {
		if r := recover(); r != nil {
			s.teardown(ec, fmt.Errorf("ws: handler panic: %v", r))
		}
	}()
	if oh := ec.shard.e.openHandler; oh != nil {
		oh.HandleOpen(ec.connOf())
	}
	// Feed buffered bytes only after the open callback, so HandleOpen always
	// observes the connection before its first message.
	if len(pipelined) > 0 {
		s.feed(ec, pipelined)
	}
}

// handleReady dispatches a single epoll event to its connection. Writable is
// serviced first to make room in socket buffers, then readable/closed/error
// conditions are handled; a panic anywhere in the dispatch tears the connection
// down. Runs on the shard loop.
func (s *shard) handleReady(r epoll.Ready) {
	ec := s.connFor(r.FD)
	if ec == nil {
		return
	}
	defer func() {
		if rec := recover(); rec != nil {
			s.teardown(ec, fmt.Errorf("ws: handler panic: %v", rec))
		}
	}()
	if r.Events&epoll.Writable != 0 {
		s.onWritable(ec)
		// onWritable may have torn the connection down on write failure;
		// don't then try to read from a closed fd.
		if ec.tornDown.Load() {
			return
		}
	}
	if r.Events&(epoll.Readable|epoll.PeerClosed|epoll.Error) != 0 {
		s.onReadable(ec)
	}
}

// onReadable drains the socket for a connection on an edge-triggered epoll, so
// it must read until EAGAIN to avoid missing a future readiness edge. It also
// coalesces: when a message is still mid-parse it will briefly spin-wait on
// EAGAIN for the rest to arrive rather than returning, since the kernel may not
// have delivered the whole frame yet. All coalescing is bounded by read count,
// spin count and a wall-clock deadline so one connection cannot monopolize the
// shard. Runs on the shard loop.
func (s *shard) onReadable(ec *engineConn) {
	reads := 0
	var deadline int64
	for {
		n, err := syscall.Read(ec.fd, s.readBuf)
		if err != nil {
			switch err {
			case syscall.EAGAIN:
				// Socket fully drained: stop, whether or not we are mid-frame.
				// The epoll is edge-triggered, so the kernel re-signals readable
				// the moment more bytes arrive and a frame split across reads
				// resumes incrementally on the next edge. We must NOT busy-wait
				// here for the rest: spinning pins the CPU and starves the peer
				// that still has to send those bytes (pathological when client
				// and server share a host), and buys no throughput.
				return
			case syscall.EINTR:
				continue
			default:
				s.teardown(ec, err)
				return
			}
		}
		if n == 0 {
			// Peer closed. If lingering (we already queued a close frame),
			// flush whatever is left before tearing down.
			if ec.lingering {
				s.drainQueued(ec)
			}
			s.teardown(ec, io.EOF)
			return
		}
		if ec.lingering {
			// Post-close: we are draining the socket only to observe EOF;
			// inbound application data is discarded.
			continue
		}
		s.feed(ec, s.readBuf[:n])
		if ec.tornDown.Load() {
			return
		}
		// A short read that left us between messages means the socket is
		// almost certainly drained; return without a speculative extra read.
		// The parser is always built by the feed above; the nil check is
		// defense against future reordering.
		if n < len(s.readBuf) && (ec.parser == nil || !ec.parser.InMessage()) {
			return
		}
		// A full buffer (or a short read mid-message) means more may be
		// pending; keep reading, bounded by count and the time deadline.
		reads++
		if reads >= coalesceReadBudget {
			return
		}
		if deadline == 0 {
			deadline = nanotime() + coalesceMaxNanos
		}
		if nanotime() >= deadline {
			return
		}
	}
}

// feed runs buf through the connection's frame parser, which dispatches
// completed messages and control frames via the engineConn callbacks. Parse
// errors are routed to handleParseErr. Runs on the shard loop.
func (s *shard) feed(ec *engineConn, buf []byte) {
	ec.ensureParser()
	if _, err := ec.parser.Parse(buf, ec); err != nil {
		s.handleParseErr(ec, err)
	}
}

// handleParseErr maps a parser error to the right teardown path. Protocol and
// close errors trigger sending a close frame and then lingering (so the peer's
// close handshake can complete); a write failure or any other error tears the
// connection down immediately. closeCause is recorded so HandleClose reports the
// originating protocol error. Runs on the shard loop.
func (s *shard) handleParseErr(ec *engineConn, err error) {
	var ce *proto.CloseError
	var pe *proto.ProtocolError
	switch {
	case errors.As(err, &ce):
		// Peer sent a Close frame: echo a Close with the same code, then
		// linger. errCloseSent means we already sent one, which is fine.
		ec.closeCause = &closeError{code: StatusCode(ce.Code), reason: ce.Reason}
		if werr := ec.connOf().Close(StatusCode(ce.Code), ""); werr != nil && werr != errCloseSent {
			s.teardown(ec, ec.closeCause)
			return
		}
		s.linger(ec)
	case errors.As(err, &pe):
		// Protocol violation: send the appropriate close status, then linger.
		ec.closeCause = &protocolError{msg: pe.Reason}
		if werr := ec.connOf().Close(StatusCode(pe.Status), ""); werr != nil && werr != errCloseSent {
			s.teardown(ec, ec.closeCause)
			return
		}
		s.linger(ec)
	case errors.Is(err, errCloseSent):
		// Close already in flight; just linger for the peer's reply.
		s.linger(ec)
	default:
		s.teardown(ec, err)
	}
}

// linger marks a connection as closing: a close frame has been queued and we
// keep the fd readable only to flush the queue and observe the peer's EOF,
// discarding any further inbound data. No-op if already torn down. Loop-only.
func (s *shard) linger(ec *engineConn) {
	if ec.tornDown.Load() {
		return
	}
	ec.lingering = true
}

// onWritable flushes a connection's outbound queue when the socket reports
// writable. It writes until the queue empties or the socket blocks again
// (EAGAIN); on full drain it disarms EPOLLOUT. An unrecoverable write error
// tears the connection down. Runs on the shard loop.
func (s *shard) onWritable(ec *engineConn) {
	ec.wmu.Lock()
	var failed error
	if !ec.closed {
		// woff is the offset of the first unsent byte in wq; advance it as
		// the kernel accepts data.
		for ec.woff < len(ec.wq) {
			n, err := writeOnce(ec.fd, ec.wq[ec.woff:])
			if err != nil {
				if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
					break
				}
				failed = err
				break
			}
			if n <= 0 {
				break
			}
			ec.woff += n
		}
		// Fully drained: reset the queue and stop asking for writable events.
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
	// Tear down outside the write lock to avoid re-entering it in teardown.
	if failed != nil {
		s.teardown(ec, errEngineWriteFailed)
	}
}

// teardown removes a connection for good: it deregisters and closes the fd,
// decrements the shard count, and fires the close handler exactly once. The
// tornDown CompareAndSwap makes it idempotent across the several code paths that
// may race to close a connection. A recorded closeCause overrides the passed
// cause so the handler sees the protocol-level reason. Runs on the shard loop.
func (s *shard) teardown(ec *engineConn, cause error) {
	// First caller wins; all later calls are no-ops.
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
	if ch := ec.shard.e.closeHandler; ch != nil {
		if ec.closeCause != nil {
			cause = ec.closeCause
		}
		ch.HandleClose(ec.connOf(), cause)
	}
}

// shutdownConns tears down every connection still registered on the shard,
// called as the loop exits. Runs on the shard loop.
func (s *shard) shutdownConns() {
	for _, ec := range s.conns {
		if ec == nil {
			continue
		}
		s.teardown(ec, errEngineShutdown)
	}
}

// engineConn is the engine's per-connection state. It bridges the duped socket
// fd and its shard to the public *Conn and the frame parser, and is itself the
// net.Conn the public Conn writes through (see the Write/writeFrame methods
// below). Fields are owned by the shard loop except where guarded by wmu, which
// protects the outbound queue and may be taken from arbitrary goroutines via the
// write methods. The per-message handler, open/close handlers and the queue
// limit are identical for every connection, so they are read from the Engine
// (ec.shard.e) at dispatch rather than copied into each engineConn.
type engineConn struct {
	fd     int           // duped socket file descriptor
	shard  *shard        // owning shard
	conn   *Conn         // public wrapper handed to callbacks (lazy; see connOf, loop-only)
	parser *proto.Parser // inbound frame parser (lazy; see ensureParser, loop-only)

	remoteAddr net.Addr // captured peer address (fd carries none)
	localAddr  net.Addr // captured local address

	subprotocol string // negotiated subprotocol; written once before shard handoff
	deflate     bool   // permessage-deflate negotiated; written once before shard handoff

	lingering  bool        // close frame queued; draining for EOF (loop-only)
	closeCause error       // protocol-level cause reported to HandleClose
	tornDown   atomic.Bool // set once teardown has run; makes it idempotent

	wmu           sync.Mutex // guards wq, woff, epolloutArmed, closed
	wq            []byte     // outbound byte queue (unsent + sent prefix)
	woff          int        // offset of first unsent byte in wq
	epolloutArmed bool       // true while EPOLLOUT is registered for this fd
	closed        bool       // true once the fd has been closed
}

// ensureParser builds the frame parser on first inbound data. Every Config
// input except the negotiated deflate flag is engine-level, so nothing else is
// copied per conn. Loop-only: feed's callers (onReadable, registerConn's
// pipelined replay) run on the shard loop, so no synchronization is needed. A
// connection that never receives a byte never allocates the parser.
func (ec *engineConn) ensureParser() {
	if ec.parser == nil {
		e := ec.shard.e
		ec.parser = proto.NewParser(proto.Config{
			IsServer:     true,
			Deflate:      ec.deflate,
			ReadLimit:    e.readLimit,
			FlateFactory: e.upgrader.FlateFactory,
		})
	}
}

// connOf returns the public *Conn wrapper, building it on first use. Loop-only:
// every site that needs it (HandleOpen, Message, Control, parse-error Close,
// HandleClose) runs on the shard loop, and user goroutines only observe the
// pointer through those loop-run callbacks, so lazy creation preserves the
// publication order of eager construction. The cached pointer keeps Conn
// identity stable across Open/Handle/Close for handlers that key on it. A
// connection that never dispatches a callback never allocates the wrapper.
func (ec *engineConn) connOf() *Conn {
	if ec.conn == nil {
		ec.buildConn()
	}
	return ec.conn
}

// buildConn holds connOf's cold construction path, outlined so connOf stays
// within the inline budget and hot dispatch sites pay only a nil-check.
func (ec *engineConn) buildConn() {
	e := ec.shard.e
	// engineConn is itself the net.Conn the public Conn writes through:
	// it funnels output into the outbound queue and rejects reads (the
	// shard loop drives reads via the parser, never through Conn).
	ec.conn = newConn(ec, nil, true, connOpts{
		subprotocol:     ec.subprotocol,
		writeBufferSize: e.upgrader.WriteBufferSize,
		maxMessageSize:  e.readLimit,
		compression:     ec.deflate,
		flateFactory:    e.upgrader.FlateFactory,
	})
}

// Message implements the parser callback for a completed data message. It maps
// the internal proto message type to the public MessageType and dispatches to
// the user Handler. Runs on the shard loop.
func (ec *engineConn) Message(typ proto.MessageType, data []byte) error {
	var mt MessageType
	switch typ {
	case proto.Text:
		mt = Text
	case proto.Binary:
		mt = Binary
	default:
		return fmt.Errorf("ws: internal error: unknown proto message type %d", typ)
	}
	return ec.shard.e.handler.Handle(ec.connOf(), mt, data)
}

// Control implements the parser callback for control frames. Pings are
// answered with a Pong carrying the same payload; Pong and Close frames need no
// action here (Close is handled via the parser's error path). Runs on the shard
// loop.
func (ec *engineConn) Control(op proto.Opcode, data []byte) error {
	if op == proto.Ping {
		return ec.connOf().writeControl(frame.OpPong, data)
	}
	return nil
}

// engineConn is itself the net.Conn the public *Conn writes through: the methods
// below (Write, writeFrame, Read, Close, the addr and deadline accessors) make
// it satisfy net.Conn and frameWriter directly, sparing a separate wrapper
// allocation per connection. They funnel output into the outbound queue and
// reject reads, since the shard loop drives reads via epoll instead.

// Write attempts an immediate non-blocking send and queues whatever the kernel
// could not accept, arming EPOLLOUT so onWritable finishes the flush. It is the
// fast path used for single-buffer writes. If the backlog would exceed the
// Engine's WriteQueueLimit the connection is scheduled for slow-consumer
// teardown. Safe to call off the shard loop; serialized by wmu.
func (ec *engineConn) Write(p []byte) (int, error) {
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	total := len(p)
	tail := p
	// Only try a direct write when the queue is empty; otherwise we must
	// preserve ordering and append behind the pending bytes.
	if len(ec.wq) == ec.woff {
		n, err := writeOnce(ec.fd, p)
		if err != nil && err != syscall.EAGAIN && err != syscall.EWOULDBLOCK {
			return 0, err
		}
		if n < 0 {
			n = 0
		}
		if n >= total {
			return total, nil
		}
		// Partial write: reset the now-consumed queue and queue the rest.
		ec.wq = ec.wq[:0]
		ec.woff = 0
		tail = p[n:]
	}
	// Enforce the slow-consumer cap on unsent bytes; teardown is deferred to
	// the loop because we hold wmu here.
	if lim := ec.shard.e.wqLimit; lim > 0 && len(ec.wq)-ec.woff > lim {
		s := ec.shard
		s.enqueue(func() { s.teardown(ec, errEngineSlowConsumer) })
		return 0, errEngineSlowConsumer
	}
	ec.wq = append(ec.wq, tail...)
	ec.armEpolloutLocked()
	return total, nil
}

// writeFrame is the vectored-write equivalent of Write: it sends a frame header
// and payload together via a single writev to avoid an intermediate copy or a
// separate syscall for the header. Any unsent remainder of either slice is
// appended to the queue in order. Safe to call off the shard loop; serialized
// by wmu.
func (ec *engineConn) writeFrame(header, payload []byte) (int, error) {
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	total := len(header) + len(payload)
	hoff, poff := 0, 0
	// Direct writev only when nothing is already queued, to keep ordering.
	if len(ec.wq) == ec.woff {
		n, err := writevOnce(ec.fd, header, payload)
		if err != nil && err != syscall.EAGAIN && err != syscall.EWOULDBLOCK {
			return 0, err
		}
		if n < 0 {
			n = 0
		}
		if n >= total {
			return total, nil
		}
		ec.wq = ec.wq[:0]
		ec.woff = 0
		// Translate the bytes accepted into per-slice offsets: the write may
		// have stopped within the header or partway through the payload.
		if n < len(header) {
			hoff = n
		} else {
			poff = n - len(header)
			hoff = len(header)
		}
	}
	if lim := ec.shard.e.wqLimit; lim > 0 && len(ec.wq)-ec.woff > lim {
		s := ec.shard
		s.enqueue(func() { s.teardown(ec, errEngineSlowConsumer) })
		return 0, errEngineSlowConsumer
	}
	ec.wq = append(ec.wq, header[hoff:]...)
	ec.wq = append(ec.wq, payload[poff:]...)
	ec.armEpolloutLocked()
	return total, nil
}

// armEpolloutLocked registers interest in writable events so onWritable will be
// called to flush the queue. It is idempotent and must be called with wmu held.
func (ec *engineConn) armEpolloutLocked() {
	if ec.epolloutArmed || ec.closed {
		return
	}
	ec.epolloutArmed = true
	_ = ec.shard.poller.Mod(ec.fd, epoll.Readable|epoll.Writable)
}

// Read always fails: the engine owns reads via epoll, so the public Conn must
// never read through this transport.
func (ec *engineConn) Read(p []byte) (int, error) { return 0, errEngineNoRead }

// Close schedules teardown of the connection on its shard loop and returns
// immediately. Idempotent via the tornDown check and teardown's own guard.
func (ec *engineConn) Close() error {
	if ec.tornDown.Load() {
		return nil
	}
	s := ec.shard
	s.enqueue(func() { s.teardown(ec, io.EOF) })
	return nil
}

// LocalAddr returns the connection's local address.
func (ec *engineConn) LocalAddr() net.Addr { return ec.localAddr }

// RemoteAddr returns the connection's peer address.
func (ec *engineConn) RemoteAddr() net.Addr { return ec.remoteAddr }

// SetDeadline is unsupported on the engine and always returns errEngineDeadline.
func (ec *engineConn) SetDeadline(t time.Time) error { return errEngineDeadline }

// SetReadDeadline is unsupported on the engine and always returns errEngineDeadline.
func (ec *engineConn) SetReadDeadline(t time.Time) error { return errEngineDeadline }

// SetWriteDeadline is unsupported on the engine and always returns errEngineDeadline.
func (ec *engineConn) SetWriteDeadline(t time.Time) error { return errEngineDeadline }

// drainQueued makes a best-effort synchronous flush of the outbound queue,
// used during lingering teardown to push a queued close frame before the fd is
// closed. It stops at the first block or error rather than waiting. Loop-only.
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

// writeOnce performs a single write(2), retrying only on EINTR. It returns the
// raw byte count and error (including EAGAIN) for the caller to interpret.
func writeOnce(fd int, p []byte) (int, error) {
	for {
		n, err := syscall.Write(fd, p)
		if err == syscall.EINTR {
			continue
		}
		return n, err
	}
}

// writevOnce performs a single gathered writev(2) of header followed by
// payload, retrying only on EINTR. When payload is empty it degrades to a
// one-element iovec. KeepAlive pins the backing arrays across the raw syscall so
// the GC cannot move or collect them while the kernel reads from the iovec
// pointers.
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
