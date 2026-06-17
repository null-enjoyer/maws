//go:build linux

package ws

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nickeodash/maws/internal/epoll"
	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/proto"
)

// engine_linux.go is the event-driven runtime: an epoll multi-shard event loop
// that serves WebSocket connections with NO goroutine per connection. The HTTP
// handler performs the handshake, hijacks the socket, dups its fd off the Go
// runtime netpoller (internal/epoll.DupConnFD), and hands the raw fd to a shard;
// from then on a single per-shard loop goroutine drives all I/O for its
// connections. Inbound bytes feed the push parser (internal/proto), which
// surfaces complete messages to Handler.Handle; the entire outbound path
// (WriteMessage / NextWriter / Ping / close framing + permessage-deflate) is the
// blocking Conn's write code UNCHANGED, routed onto a per-conn write queue
// through a custom engine net.Conn (engineNetConn).
//
// Concurrency model. Each shard owns: one epoll.Poller, one loop goroutine, an
// fd->*engineConn registry, and a task queue. The registry and the parser are
// touched ONLY by the loop goroutine (single-writer). Cross-goroutine work
// (registering a freshly-upgraded conn, an application-initiated close) is
// marshaled onto the loop via the task queue + poller.Wake(). The one piece of
// genuinely shared state is the per-conn write queue, guarded by engineConn.wmu
// so application writes (any goroutine) and the loop's EPOLLOUT drain coordinate.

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
)

// engineReadBufSize is the per-shard read buffer (shared by every connection on
// the shard, since the loop is single-threaded). Single-frame uncompressed
// messages are delivered to Handle by aliasing this buffer, valid only for the
// duration of the synchronous, inline Handle call.
const engineReadBufSize = 32 << 10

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

	shards  []*shard
	nShards int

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
	e := &Engine{
		handler:   h,
		upgrader:  opts.Upgrader,
		readLimit: opts.Upgrader.maxMessageSize(),
		nShards:   n,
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
		fd:         fd,
		shard:      s,
		remoteAddr: raddr,
		localAddr:  laddr,
		parser: proto.NewParser(proto.Config{
			IsServer:  true,
			Deflate:   compressed,
			ReadLimit: e.readLimit,
		}),
	}
	enc := &engineNetConn{ec: ec}
	ec.conn = newConn(enc, nil, true, connOpts{
		subprotocol:     subprotocol,
		writeBufferSize: e.upgrader.WriteBufferSize,
		maxMessageSize:  e.readLimit,
		compression:     compressed,
	})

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

	// conns maps fd -> connection. Owned by the loop goroutine ONLY (single
	// writer); every lookup nil-checks for a stale/reused fd.
	conns map[int]*engineConn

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
		conns:   make(map[int]*engineConn),
		readBuf: make([]byte, engineReadBufSize),
		ready:   make([]epoll.Ready, engineReadyCap),
		done:    make(chan struct{}),
	}
}

// stopNow closes a shard's poller without ever having started its loop (used to
// unwind a partially-constructed Engine on NewEngine failure).
func (s *shard) stopNow() { _ = s.poller.Close() }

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

// loop is the shard's event loop: block in EpollWait, drain the task queue, then
// dispatch each readiness event. It exits on graceful shutdown or a fatal poller
// error, tearing down all remaining connections first.
func (s *shard) loop() {
	defer close(s.done)
	for {
		n, err := s.poller.Wait(s.ready, -1)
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
	s.conns[ec.fd] = ec
	atomic.AddInt64(&s.count, 1)
	if s.e.openHandler != nil {
		s.e.openHandler.HandleOpen(ec.conn)
	}
	if len(pipelined) > 0 {
		s.feed(ec, pipelined)
	}
}

// handleReady dispatches one decoded readiness event. Per the gnet-derived
// ordering it processes EPOLLOUT (write-queue drain) before EPOLLIN, and a
// readable/peer-closed/error fd is drained through the read path which also
// observes EOF/errors and tears the connection down. Every lookup nil-checks for
// a stale/reused fd.
func (s *shard) handleReady(r epoll.Ready) {
	ec := s.conns[r.FD]
	if ec == nil {
		return // stale/reused fd: already torn down, or never ours.
	}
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
	for {
		n, err := syscall.Read(ec.fd, s.readBuf)
		if err != nil {
			switch err {
			case syscall.EAGAIN:
				return // socket drained.
			case syscall.EINTR:
				continue
			default:
				s.teardown(ec, err)
				return
			}
		}
		if n == 0 {
			// Clean EOF: the peer closed (or, when lingering, finished its close
			// handshake). Tear down.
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
	delete(s.conns, ec.fd)
	ec.wmu.Lock()
	ec.closed = true
	_ = s.poller.Del(ec.fd)
	_ = syscall.Close(ec.fd)
	ec.wmu.Unlock()
	atomic.AddInt64(&s.count, -1)
	if s.e.closeHandler != nil {
		if ec.closeCause != nil {
			cause = ec.closeCause
		}
		s.e.closeHandler.HandleClose(ec.conn, cause)
	}
}

// shutdownConns tears down every connection the shard still owns (graceful
// engine shutdown). teardown deletes from the map during iteration, which Go
// permits.
func (s *shard) shutdownConns() {
	for _, ec := range s.conns {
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
}

// Message (proto.Sink) delivers one complete inbound data message to the
// application Handler. data aliases the shard read buffer / reassembly buffer and
// is valid only for this synchronous, inline call.
func (ec *engineConn) Message(typ proto.MessageType, data []byte) error {
	var mt MessageType
	if typ == proto.Binary {
		mt = Binary
	} else {
		mt = Text
	}
	return ec.shard.e.handler.Handle(ec.conn, mt, data)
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
func (w *engineNetConn) Write(p []byte) (int, error) {
	ec := w.ec
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	total := len(p)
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
		// Partial/EAGAIN: queue the tail and arm EPOLLOUT.
		ec.wq = ec.wq[:0]
		ec.woff = 0
		ec.wq = append(ec.wq, p[n:]...)
		ec.armEpolloutLocked()
		return total, nil
	}
	// Queue non-empty: append the tail; EPOLLOUT is already armed.
	ec.wq = append(ec.wq, p...)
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

// SetDeadline / SetReadDeadline / SetWriteDeadline are no-ops: the engine does
// not use Go-runtime netpoller deadlines (the fd is detached from it).
func (w *engineNetConn) SetDeadline(t time.Time) error      { return nil }
func (w *engineNetConn) SetReadDeadline(t time.Time) error  { return nil }
func (w *engineNetConn) SetWriteDeadline(t time.Time) error { return nil }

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
