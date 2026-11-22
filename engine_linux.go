//go:build linux

package maws

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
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
	errEngineConnClosed  = errors.New("ws: engine connection closed")
	errEngineNoRead      = errors.New("ws: engine connection is not readable through Conn")
	errEngineWriteFailed = errors.New("ws: engine write failed")
	errEngineShutdown    = errors.New("ws: engine shutting down")
	errEngineDeadline    = errors.New("ws: deadlines are not supported on the Engine; use an app-side idle timer + CloseNow")
	// slow-consumer teardown cause: outbound backlog exceeded WriteQueueLimit
	errEngineSlowConsumer = errors.New("ws: engine outbound queue exceeded WriteQueueLimit (slow consumer)")
)

// defaultWriteQueueLimitFloor is the min outbound backlog when WriteQueueLimit is unset
const defaultWriteQueueLimitFloor = 4 << 20

// engineReadBufSize bounds each shard's read scratch. Coalesced complete frames
// can use the parser's aliasing path.
const engineReadBufSize = 2 << 20

// engineReadyCap is the max number of ready FDs reaped per epoll Wait
const engineReadyCap = 128

// Engine serves plaintext ws:// connections on Linux using epoll.
// It delivers messages through [Handler]. Callbacks must not block and may run
// concurrently across connections. Use a proxy to terminate TLS.
type Engine struct {
	handler      Handler      // required per-message callback
	openHandler  OpenHandler  // optional, nil if unimplemented
	closeHandler CloseHandler // optional, nil if unimplemented
	upgrader     Upgrader
	readLimit    int64 // max message size applied to each parser
	wqLimit      int   // per-connection outbound backlog cap in bytes

	shards     []*shard // event-loop shards, indexed by fd % nShards
	nShards    int
	spinBudget int // post-activity zero-timeout poll cycles before parking

	closed     atomic.Bool // set once Close begins, rejects new handshakes
	closeOnce  sync.Once   // guards the shutdown sequence
	listenerMu sync.Mutex
	listeners  map[*engineListener]struct{}
}

// NewEngine starts opts.Workers epoll shards and returns an Engine ready to serve.
// On failure it tears down any shards already created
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
		// Floor must cover the largest whole frame we may queue - header plus
		// payload - since the write gate rejects on the framed length, not the payload
		wq = defaultWriteQueueLimitFloor
		lim := opts.maxMessageSize()
		// header-adjust without overflowing int64 (lim may be near its own max)
		if lim > int64(wq)-frame.MaxHeaderSize {
			// clamp so int(lim)+header cannot overflow int on a 32-bit build
			if lim > int64(math.MaxInt)-frame.MaxHeaderSize {
				wq = math.MaxInt
			} else {
				wq = int(lim) + frame.MaxHeaderSize
			}
		}
	}
	spin := opts.SpinBudget
	// Zero selects the default, a negative value disables spinning (budget 0)
	if spin == 0 {
		spin = defaultSpinBudget
	} else if spin < 0 {
		spin = 0
	}
	e := &Engine{
		handler:    h,
		upgrader:   opts.Upgrader,
		readLimit:  opts.maxMessageSize(),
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
	// Start loops only after every shard exists, so a mid-construction failure
	// never leaves orphaned goroutines running
	for _, s := range e.shards {
		go s.loop()
	}
	return e, nil
}

// Handler returns an http.Handler that performs the handshake and hands the socket
// to the engine. After upgrade the HTTP goroutine returns and the shard loop drives
// the conn. It serves plaintext only - a TLS request is rejected with HTTP 400.
func (e *Engine) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.closed.Load() {
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			return
		}
		if r.TLS != nil {
			// The engine cannot epoll a *tls.Conn fd - reject so the drop is observable, not silent
			http.Error(w, "engine does not support TLS connections", http.StatusBadRequest)
			return
		}
		netConn, br, subprotocol, compressed, err := e.upgrader.handshake(w, r)
		if err != nil {
			return
		}
		// Error is best-effort: register already closed the fd on failure and
		// there is no HTTP response left to write
		if err := e.register(netConn, br, subprotocol, compressed); err != nil {
			_ = err
		}
	})
}

// register takes ownership of an upgraded connection, captures bytes buffered
// past the handshake, and schedules registration on its shard.
func (e *Engine) register(netConn net.Conn, br *bufio.Reader, subprotocol string, compressed bool) error {
	// Capture the addresses before handing the socket to its shard
	raddr := netConn.RemoteAddr()
	laddr := netConn.LocalAddr()

	fd, err := epoll.DupConnFD(netConn)
	if err != nil {
		_ = netConn.Close()
		return err
	}

	// The reader may hold the start of the first frame(s), copied out to replay
	// after registration rather than lost when netConn is closed
	var pipelined []byte
	if n := br.Buffered(); n > 0 {
		if b, perr := br.Peek(n); perr == nil {
			pipelined = append(pipelined, b...)
		}
	}

	_ = netConn.Close()

	// Pin to a shard by fd - all of its I/O runs on that loop. Parser and Conn are
	// built lazily on the loop (ensureParser, connOf), so a connection that never
	// receives a byte allocates neither. Only the two negotiated inputs are stored
	s := e.shards[fd%e.nShards]
	ec := &engineConn{
		fd:          fd,
		shard:       s,
		remoteAddr:  raddr,
		localAddr:   laddr,
		subprotocol: subprotocol,
		deflate:     compressed,
	}

	// The shutdown recheck and enqueue are atomic under regMu. Rejected registrations
	// close their fd, and enqueued work is processed before shutdown completes.
	s.regMu.Lock()
	if e.closed.Load() || s.stopping.Load() {
		s.regMu.Unlock()
		_ = syscall.Close(fd)
		return errEngineShutdown
	}
	// Registration (epoll Add, open callback, pipelined replay) must run on the
	// shard goroutine
	s.enqueue(func() { s.registerConn(ec, pipelined) })
	s.regMu.Unlock()
	return nil
}

// Count returns the total number of live connections across all shards. Under
// concurrent registration and teardown the result is an instantaneous approximation
func (e *Engine) Count() int {
	var total int64
	for _, s := range e.shards {
		total += atomic.LoadInt64(&s.count)
	}
	return int(total)
}

// Close stops admitting handshakes, wakes and drains every shard loop, then closes
// the epoll instances. Safe to call multiple times. Call it outside Engine
// callbacks because it waits for those callbacks to return.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.closed.Store(true)
		e.closeListeners()
		// Signal stop and wake every loop first so they drain in parallel.
		// stopping is set under regMu so it is ordered against a concurrent
		// register: a register that already enqueued its task runs before the
		// loop exits, one that has not enqueued yet observes stopping and drops
		for _, s := range e.shards {
			s.regMu.Lock()
			s.stopping.Store(true)
			s.regMu.Unlock()
			_ = s.poller.Wake()
		}
		for _, s := range e.shards {
			<-s.done
		}
		// Close the epoll fds only once no loop can touch them again
		for _, s := range e.shards {
			_ = s.poller.Close()
		}
	})
	return nil
}

// shard is one independent reactor: an epoll instance plus the single loop
// goroutine that services it. Every field except the synchronized ones noted
// below is loop-owned and must not be touched from elsewhere
type shard struct {
	e      *Engine
	poller *epoll.Poller

	nShards int // copy of Engine.nShards, used to map fd -> conns index

	conns []*engineConn // live connections, indexed by fd/nShards

	readBuf []byte
	ready   []epoll.Ready

	// lender recycles reassembly buffers across the shard's parsers. Loop-owned.
	lender proto.Lender

	// ctrlBuf encodes a bypassed control frame (auto-pong or close) on the loop
	// when c.mu is contended (see engineConn.Control / handleParseErr). Loop-owned,
	// so one scratch is reused across the shard
	ctrlBuf [frame.MaxHeaderSize + frame.MaxControlPayload]byte

	taskMu sync.Mutex // guards tasks
	tasks  []func()   // cross-goroutine work to run on the loop

	// regMu orders register's shutdown recheck + enqueue against Engine.Close
	// setting stopping. Lock order: regMu -> taskMu -> poller.mu
	regMu sync.Mutex

	count    int64         // atomic, summed by Count
	stopping atomic.Bool   // set to request loop shutdown
	done     chan struct{} // closed by loop on exit

	// Pending loop-side handshakes (engine_admit_linux.go). Loop-owned
	hs             []*engineHandshake // indexed by fd/nShards
	hsHead, hsTail *engineHandshake   // admission order
	hsCount        int
	hsBudget       int
	hsOut          handshakeBuffer
	hsResp         engineHandshakeResponse
	admit          admitStats
}

// newShard allocates a shard bound to poller p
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

// stopNow closes the shard's epoll instance, used to unwind shards during a
// failed NewEngine before their loops have started
func (s *shard) stopNow() { _ = s.poller.Close() }

// setConn records ec at its fd-derived index, growing conns as needed. Loop-only
func (s *shard) setConn(ec *engineConn) {
	// fd%nShards shards the conn, so fd/nShards is a dense per-shard index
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

// connFor returns the connection registered for fd, or nil. Loop-only
func (s *shard) connFor(fd int) *engineConn {
	idx := fd / s.nShards
	if idx < 0 || idx >= len(s.conns) {
		return nil
	}
	return s.conns[idx]
}

// enqueue queues f to run on the shard loop and wakes it. Safe from any goroutine
func (s *shard) enqueue(f func()) {
	s.taskMu.Lock()
	s.tasks = append(s.tasks, f)
	s.taskMu.Unlock()
	_ = s.poller.Wake()
}

// runTasks drains and executes the queued cross-goroutine tasks. Loop-only
func (s *shard) runTasks() (ran bool) {
	s.taskMu.Lock()
	if len(s.tasks) == 0 {
		s.taskMu.Unlock()
		return false
	}
	// Detach under the lock, run unlocked, so a task may enqueue more work
	// without deadlocking
	tasks := s.tasks
	s.tasks = nil
	s.taskMu.Unlock()
	for _, f := range tasks {
		f()
	}
	return true
}

// defaultSpinBudget is the SpinBudget used when EngineOptions leaves it unset
const defaultSpinBudget = 128

// enginePollTimeoutMs bounds idle syscall parking for stop-the-world progress
const enginePollTimeoutMs = 100

// idlePoll reports whether a poll was idle: it waited the full idle tick
// (within timer slack) and neither returned events nor ran tasks. Shorter
// timeouts, wake-ups and EINTR returns are not idle.
func idlePoll(timeoutMs int, parked time.Time, n int, ran bool) bool {
	const tick = enginePollTimeoutMs * time.Millisecond
	return timeoutMs == enginePollTimeoutMs && n == 0 && !ran && time.Since(parked) >= tick*9/10
}

const (
	lenderActive = iota
	lenderIdle
	lenderNeither
)

// lenderPoll classifies a poll for the lender. An empty poll shortened by a
// handshake deadline is neither idle nor activity.
func lenderPoll(timeoutMs int, parked time.Time, n int, ran bool) int {
	switch {
	case idlePoll(timeoutMs, parked, n, ran):
		return lenderIdle
	case timeoutMs > 0 && timeoutMs < enginePollTimeoutMs && n == 0 && !ran:
		return lenderNeither
	}
	return lenderActive
}

// Bounds on the read-drain loop in onReadable, so one busy connection cannot
// starve the rest of the shard
const (
	coalesceReadBudget = 1024      // max successful reads per onReadable call
	coalesceMaxNanos   = 1_000_000 // wall-clock cap per onReadable call (1ms)
)

// loop is the shard's event-loop goroutine: it waits for epoll readiness, runs
// queued tasks, and dispatches ready connections until a poller error or stop
// request, then tears down its connections and exits (closing done). Adaptive spin:
// after activity it polls zero-timeout for up to spinBudget cycles before blocking
func (s *shard) loop() {
	defer close(s.done)
	budget := s.e.spinBudget
	spin := 0
	for {
		timeout := s.pollTimeout(spin)
		var parked time.Time
		if timeout == enginePollTimeoutMs {
			parked = time.Now()
		}
		n, err := s.poller.Wait(s.ready, timeout)
		if err != nil {
			s.regMu.Lock()
			s.stopping.Store(true)
			s.regMu.Unlock()
			s.runTasks()
			s.shutdownConns()
			return
		}
		ran := s.runTasks()
		if s.stopping.Load() {
			// Final drain: a registerConn task enqueued just before stopping was
			// set may still be queued. Run it so it closes its duped fd (it
			// re-checks stopping and skips Add) rather than leaking it
			s.runTasks()
			s.shutdownConns()
			return
		}
		s.admitTick()
		// Non-blocking poll spends a credit. Activity on a blocking poll refills the
		// budget to keep the loop hot during bursts
		if timeout == 0 {
			spin--
		} else if n > 0 {
			spin = budget
		}
		// Consecutive idle polls release unused reassembly buffers
		switch lenderPoll(timeout, parked, n, ran) {
		case lenderIdle:
			s.lender.Idle()
		case lenderActive:
			s.lender.Active()
		}
		for i := 0; i < n; i++ {
			s.handleReady(s.ready[i])
		}
	}
}

// registerConn admits a connection: adds the fd to epoll (readable-only), records
// it, fires the open handler, and replays any bytes pipelined past the handshake
// A panic in the open handler or initial parse becomes a teardown. Loop-only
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
	// Feed only after the open callback, so HandleOpen observes the connection
	// before its first message
	if len(pipelined) > 0 {
		s.feed(ec, pipelined)
	}
}

// handleReady dispatches a single epoll event. Writable is serviced first to
// make room in socket buffers, then readable/closed/error. A panic anywhere
// tears the connection down. Loop-only
func (s *shard) handleReady(r epoll.Ready) {
	ec := s.connFor(r.FD)
	if ec == nil {
		if s.hsCount != 0 {
			s.handshakeReady(r)
		}
		return
	}
	defer func() {
		if rec := recover(); rec != nil {
			s.teardown(ec, fmt.Errorf("ws: handler panic: %v", rec))
		}
	}()
	if r.Events&epoll.Writable != 0 {
		s.onWritable(ec)
		// onWritable may have torn down on write failure - don't read a closed fd
		if ec.tornDown.Load() {
			return
		}
	}
	if r.Events&(epoll.Readable|epoll.PeerClosed|epoll.Error) != 0 {
		s.onReadable(ec)
	}
}

// onReadable drains the socket under level-triggered epoll: it coalesces the
// available data until EAGAIN, bounded by read count and a wall-clock deadline
// Stopping early is safe - level-triggered epoll re-signals on the next Wait
// while the socket stays readable. Loop-only
func (s *shard) onReadable(ec *engineConn) {
	reads := 0
	var deadline int64
	for {
		n, err := syscall.Read(ec.fd, s.readBuf)
		if err != nil {
			switch err {
			case syscall.EAGAIN:
				// Drained: stop even mid-frame. Level-triggered epoll re-signals on
				// the next Wait when more arrives. Busy-waiting here only pins CPU
				// and starves the peer still sending those bytes
				return
			case syscall.EINTR:
				continue
			default:
				s.teardown(ec, err)
				return
			}
		}
		if n == 0 {
			// Peer closed. If lingering, flush the queued close frame first
			if ec.lingering {
				s.drainQueued(ec)
			}
			s.teardown(ec, io.EOF)
			return
		}
		if !ec.lingering {
			s.feed(ec, s.readBuf[:n])
			if ec.tornDown.Load() {
				return
			}
			// A short read between messages permits yielding without another read
			// under level-triggered epoll
			if n < len(s.readBuf) && (ec.parser == nil || !ec.parser.InMessage()) {
				return
			}
		}
		// Post-close (lingering) we discard inbound data but still fall through
		// to the fairness accounting, so a peer flooding after our close is
		// bounded by the same read-budget and wall-clock deadline. Otherwise:
		// full buffer or short read mid-message, more may be pending, keep reading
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

// feed runs buf through the frame parser, which dispatches messages and control
// frames via the engineConn callbacks. Parse errors go to handleParseErr. Loop-only
func (s *shard) feed(ec *engineConn, buf []byte) {
	ec.ensureParser()
	if _, err := ec.parser.Parse(buf, ec); err != nil {
		s.handleParseErr(ec, err)
	}
}

// handleParseErr maps a parser error to a teardown path. Protocol and close
// errors attempt to flush a close frame before teardown, without waiting for the
// peer's reply. Other errors tear down immediately. closeCause preserves the originating
// close or protocol error for HandleClose. Loop-only
func (s *shard) handleParseErr(ec *engineConn, err error) {
	var ce *proto.CloseError
	var pe *proto.ProtocolError
	switch {
	case errors.As(err, &ce):
		// Peer Close frame: echo the same code, then linger. errCloseSent (we
		// already sent one) is fine
		ec.closeCause = &closeError{code: StatusCode(ce.Code), reason: ce.Reason}
		if werr := ec.engineClose(StatusCode(ce.Code), ""); werr != nil && werr != errCloseSent {
			s.teardown(ec, ec.closeCause)
			return
		}
		s.linger(ec)
	case errors.As(err, &pe):
		ec.closeCause = &protocolError{msg: pe.Reason}
		if werr := ec.engineClose(StatusCode(pe.Status), ""); werr != nil && werr != errCloseSent {
			s.teardown(ec, ec.closeCause)
			return
		}
		s.linger(ec)
	case errors.Is(err, errCloseSent):
		s.linger(ec)
	default:
		s.teardown(ec, err)
	}
}

// linger marks a connection as closing: flush the queued close frame, then tear
// the transport down once it drains rather than waiting for the peer's EOF. If
// the frame cannot be flushed now, onWritable completes the teardown on drain
// No-op if already torn down. Loop-only
func (s *shard) linger(ec *engineConn) {
	if ec.tornDown.Load() {
		return
	}
	ec.lingering = true
	s.drainQueued(ec)
	ec.wmu.Lock()
	drained := ec.woff >= len(ec.wq)
	ec.wmu.Unlock()
	if drained {
		s.teardown(ec, io.EOF)
	}
}

// onWritable flushes the outbound queue when the socket reports writable: it
// writes until the queue empties or blocks (EAGAIN), disarming EPOLLOUT on full
// drain. An unrecoverable write error tears the connection down. Loop-only
func (s *shard) onWritable(ec *engineConn) {
	ec.wmu.Lock()
	var failed error
	drained := false
	if !ec.closed {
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
		if failed == nil {
			if ec.woff == len(ec.wq) {
				ec.compactLocked()
			}
			if len(ec.wq) == 0 {
				drained = true
				if ec.epolloutArmed {
					ec.epolloutArmed = false
					_ = s.poller.Mod(ec.fd, epoll.Readable)
				}
			}
		}
	}
	ec.wmu.Unlock()
	// Tear down outside the write lock to avoid re-entering it in teardown
	if failed != nil {
		s.teardown(ec, errEngineWriteFailed)
		return
	}
	// A lingering connection whose close frame has flushed is done regardless of
	// whether the peer ever closes TCP
	if drained && ec.lingering {
		s.teardown(ec, io.EOF)
	}
}

// teardown removes a connection for good: deregisters and closes the fd,
// decrements the shard count, and fires the close handler exactly once. The
// tornDown CAS makes it idempotent across the racing close paths. A recorded
// closeCause overrides cause so the handler sees the protocol reason. Loop-only
func (s *shard) teardown(ec *engineConn, cause error) {
	if !ec.tornDown.CompareAndSwap(false, true) {
		return
	}
	if idx := ec.fd / s.nShards; idx >= 0 && idx < len(s.conns) {
		s.conns[idx] = nil
	}
	ec.wmu.Lock()
	ec.closed = true
	ec.wq = nil
	ec.woff = 0
	ec.epolloutArmed = false
	if s.poller != nil {
		_ = s.poller.Del(ec.fd)
	}
	_ = syscall.Close(ec.fd)
	ec.wmu.Unlock()
	if ec.conn != nil {
		ec.conn.stopControl()
	}
	if ec.parser != nil {
		ec.parser.Close()
		ec.parser = nil
	}
	atomic.AddInt64(&s.count, -1)
	if ch := ec.shard.e.closeHandler; ch != nil {
		if ec.closeCause != nil {
			cause = ec.closeCause
		}
		// Contain a HandleClose panic here: teardown runs on paths with no outer
		// recover (shutdownConns, the enqueued teardown task, the register/ready
		// recover-defers after their recover already fired). This mirrors the
		// containment Handle and HandleOpen already get in handleReady/registerConn
		safeHandleClose(ch, ec.connOf(), cause)
	}
}

// safeHandleClose invokes an app CloseHandler so a panic in it cannot escape and
// kill the shard loop goroutine
func safeHandleClose(ch CloseHandler, c *Conn, cause error) {
	defer func() { _ = recover() }()
	ch.HandleClose(c, cause)
}

// shutdownConns tears down every connection still registered, as the loop exits
// Loop-only
func (s *shard) shutdownConns() {
	s.dropHandshakes(nil)
	for _, ec := range s.conns {
		if ec == nil {
			continue
		}
		s.teardown(ec, errEngineShutdown)
	}
}

// engineConn is the engine's per-connection state, bridging the duped socket fd
// and its shard to the public *Conn and the frame parser. It is itself the
// net.Conn the public Conn writes through (see Write/writeFrame). Fields are
// loop-owned except those guarded by wmu (the outbound queue, written from
// arbitrary goroutines via the write methods)
type engineConn struct {
	fd     int // duped socket file descriptor
	shard  *shard
	conn   *Conn         // public wrapper (lazy, see connOf)
	parser *proto.Parser // inbound frame parser (lazy, see ensureParser)

	remoteAddr net.Addr // captured peer address (fd carries none)
	localAddr  net.Addr

	subprotocol string // written once before shard handoff
	deflate     bool   // written once before shard handoff

	lingering  bool // close frame queued, draining before teardown
	closeCause error
	tornDown   atomic.Bool // set once teardown has run, makes it idempotent
	noDispatch atomic.Bool // set by Close, suppresses remaining coalesced dispatch

	wmu           sync.Mutex // guards wq, woff, epolloutArmed, closed, overLimit, closeWritten
	wq            []byte     // outbound queue (unsent + sent prefix)
	woff          int        // offset of first unsent byte in wq
	epolloutArmed bool
	closed        bool
	overLimit     bool // slow-consumer teardown already scheduled
	closeWritten  bool // a close frame has been appended, a second is rejected
}

// ensureParser builds the frame parser on first inbound data, so a connection
// that never receives a byte never allocates it. Loop-only
func (ec *engineConn) ensureParser() {
	if ec.parser == nil {
		e := ec.shard.e
		ec.parser = proto.NewParser(proto.Config{
			IsServer:            true,
			Deflate:             ec.deflate,
			ReadLimit:           e.readLimit,
			CompressedReadLimit: e.upgrader.maxCompressedMessageSize(),
			FlateFactory:        e.upgrader.FlateFactory,
			Lender:              &ec.shard.lender,
		})
	}
}

// connOf returns the stable public wrapper, creating it on the shard loop.
// Off-loop writes reach it only after the wrapper has been published.
func (ec *engineConn) connOf() *Conn {
	if ec.conn == nil {
		ec.buildConn()
	}
	return ec.conn
}

// buildConn is connOf's cold path, outlined so connOf stays within the inline
// budget and hot dispatch sites pay only a nil-check
func (ec *engineConn) buildConn() {
	e := ec.shard.e
	// engineConn is itself the net.Conn the Conn writes through: output funnels
	// into the outbound queue, reads are rejected (the loop reads via the parser)
	ec.conn = newConn(ec, nil, true, connOpts{
		subprotocol:     ec.subprotocol,
		writeBufferSize: e.upgrader.WriteBufferSize,
		maxMessageSize:  e.readLimit,
		compression:     ec.deflate,
		flateFactory:    e.upgrader.FlateFactory,
	})
}

// Message is the parser callback for a completed data message: it maps the
// proto type to the public MessageType and dispatches to the Handler. Loop-only
func (ec *engineConn) Message(typ proto.MessageType, data []byte) error {
	if ec.noDispatch.Load() {
		return nil
	}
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

// Control dispatches ping/pong frames on the Engine loop
func (ec *engineConn) Control(op proto.Opcode, data []byte) error {
	if ec.noDispatch.Load() {
		return nil
	}
	if op == proto.Pong {
		if h, ok := ec.shard.e.handler.(PongHandler); ok {
			if err := h.HandlePong(ec.connOf(), data); err != nil {
				return err
			}
		}
		if ec.conn != nil {
			return ec.conn.handlePong(data)
		}
		return nil
	}
	c := ec.connOf()
	if h := c.pingHandler(); h != nil {
		return h(data)
	}
	if h, ok := ec.shard.e.handler.(PingHandler); ok {
		return h.HandlePing(c, data)
	}
	// Prefer the mutex-guarded control path, so the pong observes a concurrent
	// close or sticky write error exactly as the blocking Conn does. TryLock
	// keeps the shard loop from blocking behind an off-loop writer that holds
	// c.mu across a slow op (e.g. compression), which would stall pongs and I/O
	// for every other connection on the shard. On contention, encode the pong on
	// the loop and enqueue it through the wmu-serialized queue instead
	if c.mu.TryLock() {
		err := c.writeControlLocked(frame.OpPong, data)
		c.mu.Unlock()
		return err
	}
	return ec.queuePong(c, data)
}

// queuePong encodes an unmasked pong into the shard's loop-owned scratch and
// enqueues it through the wmu-serialized outbound queue, bypassing c.mu. Every
// data frame is enqueued as one whole Write under wmu, so the pong lands at a
// frame boundary and can never split a data frame's header from its payload. The
// closeSent check shares the enqueue's wmu critical section, so a pong is never
// queued behind a close the peer has already been sent. Used only when c.mu is
// held off-loop. Loop-only
func (ec *engineConn) queuePong(c *Conn, data []byte) error {
	if len(data) > frame.MaxControlPayload {
		return ErrControlTooLong
	}
	buf := ec.shard.ctrlBuf[:]
	h := frame.Header{FIN: true, Opcode: frame.OpPong, Length: int64(len(data))}
	start, err := encodeHeaderInto(buf, h)
	if err != nil {
		return err
	}
	copy(buf[frame.MaxHeaderSize:], data)
	p := buf[start : frame.MaxHeaderSize+len(data)]
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if c.closeSent.Load() {
		// A close has been (or is being) sent, a pong must never follow it
		return nil
	}
	_, err = ec.writeLocked(p)
	return err
}

// engineClose sends a close frame from the shard loop without blocking on c.mu:
// on TryLock it uses the mutex-guarded path (identical gating to Conn.Close,
// including closeSent/writeErr), and on contention it encodes the close on the
// loop and enqueues it through wmu. The close is emitted unless one was already
// sent. Loop-only
func (ec *engineConn) engineClose(code StatusCode, reason string) error {
	if code != statusNoStatusReceived && !frame.IsValidSentCloseCode(int(code)) {
		return ErrInvalidCloseCode
	}
	payload := formatClose(code, reason)
	c := ec.connOf()
	if c.mu.TryLock() {
		err := c.writeControlLocked(frame.OpClose, payload)
		c.mu.Unlock()
		return err
	}
	return ec.queueClose(c, payload)
}

// queueClose encodes a close frame into the shard scratch and enqueues it through
// wmu without taking c.mu, used when the loop finds c.mu contended. It sets
// closeSent under wmu so a later pong bypass is suppressed, and returns
// errCloseSent if a close was already sent (idempotent, matching the mutex path)
// Loop-only
func (ec *engineConn) queueClose(c *Conn, payload []byte) error {
	buf := ec.shard.ctrlBuf[:]
	h := frame.Header{FIN: true, Opcode: frame.OpClose, Length: int64(len(payload))}
	start, err := encodeHeaderInto(buf, h)
	if err != nil {
		return err
	}
	copy(buf[frame.MaxHeaderSize:], payload)
	p := buf[start : frame.MaxHeaderSize+len(payload)]
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if c.closeSent.Load() {
		return errCloseSent
	}
	if _, err := ec.writeLocked(p); err != nil {
		return err
	}
	c.closeSent.Store(true)
	c.stopControl()
	return nil
}

// The methods below (Write, writeFrame, Read, Close, addr and deadline
// accessors) make engineConn satisfy net.Conn and frameWriter directly, sparing
// a separate wrapper allocation per connection

// Write attempts an immediate non-blocking send and queues whatever the kernel
// rejects, arming EPOLLOUT so onWritable finishes the flush. A write that would
// push the backlog past WriteQueueLimit is rejected with errEngineSlowConsumer
// and schedules a slow-consumer teardown, rather than being queued or left
// half-written on the wire. Safe off the shard loop, serialized by wmu
func (ec *engineConn) Write(p []byte) (int, error) {
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	return ec.writeLocked(p)
}

// writeLocked is Write's body once wmu is held. The bypass control paths
// (queuePong, queueClose) reuse it so their closeSent check and the enqueue
// share one wmu critical section. It is the single enforcement point for "no
// frame after close": the app write path checks closeSent under c.mu before it
// encodes, so a close committed on the loop (queueClose) between that check and
// this append would otherwise let a data frame land after the CLOSE frame, which
// RFC 6455 5.5.1 forbids. Reject any non-close frame once closeSent is set, and
// reject a second close once one was appended (closeWritten), so nothing of any
// kind can follow a close and no double close reaches the wire. Must hold wmu
func (ec *engineConn) writeLocked(p []byte) (int, error) {
	if ec.closed {
		return 0, errEngineConnClosed
	}
	c := ec.connOf()
	isClose := len(p) > 0 && frame.Opcode(p[0]&0x0f) == frame.OpClose
	if isClose {
		// The close itself is idempotent: only the first CLOSE may be appended. A
		// second (app Conn.Close racing the loop's queueClose, where isClose bypasses
		// the closeSent gate) is rejected here so two CLOSE frames never land, which
		// RFC 6455 5.5.1 forbids. closeWritten is wmu-owned, distinct from closeSent
		// (writeControlLocked pre-sets closeSent for the legitimate first close)
		if ec.closeWritten {
			return 0, errCloseSent
		}
		// Mirror writeControlLocked: set before the write so no later append can
		// observe closeSent false while a close is on its way to the wire
		c.closeSent.Store(true)
		c.stopControl()
		ec.closeWritten = true
	} else if c.closeSent.Load() {
		return 0, errCloseSent
	}
	total := len(p)
	tail := p
	lim := ec.shard.e.wqLimit
	// Direct write only when the queue is empty, otherwise append behind the
	// pending bytes to preserve ordering
	if len(ec.wq) == ec.woff {
		// Reject before touching the wire so an over-limit write never leaves a
		// partial frame the peer cannot resynchronize from
		if lim > 0 && total > lim {
			return 0, ec.overLimitLocked()
		}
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
		ec.wq = ec.wq[:0]
		ec.woff = 0
		tail = p[n:]
	}
	if lim > 0 && len(ec.wq)-ec.woff+len(tail) > lim {
		return 0, ec.overLimitLocked()
	}
	ec.reserveQueueLocked(len(tail))
	ec.wq = append(ec.wq, tail...)
	ec.armEpolloutLocked()
	return total, nil
}

// writeFrame is the vectored equivalent of Write: it sends header and payload
// together via a single writev, avoiding an intermediate copy or a separate
// header syscall. Any unsent remainder is queued in order. Safe off the shard
// loop, serialized by wmu
func (ec *engineConn) writeFrame(header, payload []byte) (int, error) {
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	// Same no-frame-after-close gate as writeLocked (see there). A close never
	// reaches this vectored path, but a data frame appended after a close would,
	// so gate it on closeSent. If a close ever did arrive, dedup it on
	// closeWritten so a second CLOSE cannot follow the first
	c := ec.connOf()
	isClose := len(header) > 0 && frame.Opcode(header[0]&0x0f) == frame.OpClose
	if isClose {
		if ec.closeWritten {
			return 0, errCloseSent
		}
		c.closeSent.Store(true)
		c.stopControl()
		ec.closeWritten = true
	} else if c.closeSent.Load() {
		return 0, errCloseSent
	}
	total := len(header) + len(payload)
	hoff, poff := 0, 0
	lim := ec.shard.e.wqLimit
	if len(ec.wq) == ec.woff {
		// Reject before the writev so an over-limit frame never lands partially
		// on the wire
		if lim > 0 && total > lim {
			return 0, ec.overLimitLocked()
		}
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
		// Split the accepted count into per-slice offsets: the write may have
		// stopped within the header or partway through the payload
		if n < len(header) {
			hoff = n
		} else {
			poff = n - len(header)
			hoff = len(header)
		}
	}
	if lim > 0 && len(ec.wq)-ec.woff+(len(header)-hoff)+(len(payload)-poff) > lim {
		return 0, ec.overLimitLocked()
	}
	ec.reserveQueueLocked(len(header) - hoff + len(payload) - poff)
	ec.wq = append(ec.wq, header[hoff:]...)
	ec.wq = append(ec.wq, payload[poff:]...)
	ec.armEpolloutLocked()
	return total, nil
}

// overLimitLocked handles an outbound-queue overflow: it schedules a
// slow-consumer teardown on the shard loop (which releases the fd and the shard
// count) and returns the cause. Scheduling once per connection keeps repeated
// over-limit writes from enqueuing duplicate teardowns. Must hold wmu
func (ec *engineConn) overLimitLocked() error {
	if !ec.overLimit {
		ec.overLimit = true
		s := ec.shard
		s.enqueue(func() { s.teardown(ec, errEngineSlowConsumer) })
	}
	return errEngineSlowConsumer
}

// reserveQueueLocked reclaims sent bytes only when an append needs space.
// Callers check the unsent byte limit before reserving. Must hold wmu
func (ec *engineConn) reserveQueueLocked(extra int) {
	if extra <= cap(ec.wq)-len(ec.wq) {
		return
	}
	pending := len(ec.wq) - ec.woff
	required := pending + extra
	if required <= cap(ec.wq) {
		ec.compactLocked()
		return
	}
	capacity := cap(ec.wq)
	if capacity <= math.MaxInt/2 {
		capacity *= 2
	} else {
		capacity = math.MaxInt
	}
	if capacity < required {
		capacity = required
	}
	if limit := ec.shard.e.wqLimit; limit > 0 && capacity > limit {
		capacity = limit
	}
	next := make([]byte, pending, capacity)
	copy(next, ec.wq[ec.woff:])
	ec.wq = next
	ec.woff = 0
}

// compactLocked removes the sent prefix when an append needs space or the
// queue has fully drained. Must hold wmu
func (ec *engineConn) compactLocked() {
	if ec.woff == 0 {
		return
	}
	if ec.woff >= len(ec.wq) {
		ec.wq = ec.wq[:0]
	} else {
		n := copy(ec.wq, ec.wq[ec.woff:])
		ec.wq = ec.wq[:n]
	}
	ec.woff = 0
}

// armEpolloutLocked registers writable interest so onWritable flushes the queue
// Idempotent, must be called with wmu held
func (ec *engineConn) armEpolloutLocked() {
	if ec.epolloutArmed || ec.closed {
		return
	}
	ec.epolloutArmed = true
	_ = ec.shard.poller.Mod(ec.fd, epoll.Readable|epoll.Writable)
}

// Read always fails: the engine owns reads via epoll, never the Conn
func (ec *engineConn) Read(p []byte) (int, error) { return 0, errEngineNoRead }

// Close schedules teardown on the shard loop and returns immediately. Idempotent
func (ec *engineConn) Close() error {
	if ec.tornDown.Load() {
		return nil
	}
	ec.noDispatch.Store(true)
	s := ec.shard
	s.enqueue(func() { s.teardown(ec, io.EOF) })
	return nil
}

// LocalAddr returns the connection's local address
func (ec *engineConn) LocalAddr() net.Addr { return ec.localAddr }

// RemoteAddr returns the connection's peer address
func (ec *engineConn) RemoteAddr() net.Addr { return ec.remoteAddr }

// SetDeadline is unsupported on the engine and always returns errEngineDeadline
func (ec *engineConn) SetDeadline(t time.Time) error { return errEngineDeadline }

// SetReadDeadline is unsupported on the engine and always returns errEngineDeadline
func (ec *engineConn) SetReadDeadline(t time.Time) error { return errEngineDeadline }

// SetWriteDeadline is unsupported on the engine and always returns errEngineDeadline
func (ec *engineConn) SetWriteDeadline(t time.Time) error { return errEngineDeadline }

// drainQueued makes a best-effort synchronous flush of the outbound queue,
// pushing a queued close frame before the fd closes. It stops at the first block
// or error. Loop-only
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
// raw byte count and error (including EAGAIN) for the caller to interpret
func writeOnce(fd int, p []byte) (int, error) {
	for {
		n, err := syscall.Write(fd, p)
		if err == syscall.EINTR {
			continue
		}
		return n, err
	}
}

// writevOnce performs a single gathered writev(2) of header followed by payload
// (a one-element iovec when payload is empty), retrying only on EINTR. KeepAlive
// pins the backing arrays so the GC cannot move or collect them while the kernel
// reads from the iovec pointers
func writevOnce(fd int, h, p []byte) (int, error) {
	// An empty header would make &h[0] an out-of-range index, so fall back to a
	// plain write of the payload
	if len(h) == 0 {
		return writeOnce(fd, p)
	}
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
