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
	errEngineConnClosed   = errors.New("ws: engine connection closed")
	errEngineNoRead       = errors.New("ws: engine connection is not readable through Conn")
	errEngineWriteFailed  = errors.New("ws: engine write failed")
	errEngineShutdown     = errors.New("ws: engine shutting down")
	errEngineDeadline     = errors.New("ws: deadlines are not supported on the Engine; use an app-side idle timer + CloseNow")
	errEngineSlowConsumer = errors.New("ws: engine outbound queue exceeded WriteQueueLimit (slow consumer)")
)

const defaultWriteQueueLimitFloor = 4 << 20

const engineReadBufSize = 256 << 10

const engineReadyCap = 128

type Engine struct {
	handler      Handler
	openHandler  OpenHandler
	closeHandler CloseHandler
	upgrader     Upgrader
	readLimit    int64
	wqLimit      int

	shards     []*shard
	nShards    int
	spinBudget int

	closed    atomic.Bool
	closeOnce sync.Once
}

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
		wq = defaultWriteQueueLimitFloor
		if lim := opts.Upgrader.maxMessageSize(); lim > int64(wq) {
			wq = int(lim)
		}
	}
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
		if err := e.register(netConn, br, subprotocol, compressed); err != nil {
			_ = err
		}
	})
}

func (e *Engine) register(netConn net.Conn, br *bufio.Reader, subprotocol string, compressed bool) error {
	raddr := netConn.RemoteAddr()
	laddr := netConn.LocalAddr()

	fd, err := epoll.DupConnFD(netConn)
	if err != nil {
		_ = netConn.Close()
		return err
	}

	var pipelined []byte
	if n := br.Buffered(); n > 0 {
		if b, perr := br.Peek(n); perr == nil {
			pipelined = append(pipelined, b...)
		}
	}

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

	if e.closed.Load() || s.stopping.Load() {
		_ = syscall.Close(fd)
		return errEngineShutdown
	}

	s.enqueue(func() { s.registerConn(ec, pipelined) })
	return nil
}

func (e *Engine) Count() int {
	var total int64
	for _, s := range e.shards {
		total += atomic.LoadInt64(&s.count)
	}
	return int(total)
}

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

type shard struct {
	e      *Engine
	poller *epoll.Poller

	nShards int

	conns []*engineConn

	readBuf []byte
	ready   []epoll.Ready

	taskMu sync.Mutex
	tasks  []func()

	count    int64
	stopping atomic.Bool
	done     chan struct{}
}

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

func (s *shard) stopNow() { _ = s.poller.Close() }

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

func (s *shard) connFor(fd int) *engineConn {
	idx := fd / s.nShards
	if idx < 0 || idx >= len(s.conns) {
		return nil
	}
	return s.conns[idx]
}

func (s *shard) enqueue(f func()) {
	s.taskMu.Lock()
	s.tasks = append(s.tasks, f)
	s.taskMu.Unlock()
	_ = s.poller.Wake()
}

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

const defaultSpinBudget = 128

const (
	coalesceSpinBudget  = 256
	coalesceReadBudget  = 1024
	coalescePauseCycles = 512
	coalesceMaxNanos    = 1_000_000
)

func (s *shard) loop() {
	defer close(s.done)
	budget := s.e.spinBudget
	spin := 0
	for {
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
	if ec.openHandler != nil {
		ec.openHandler.HandleOpen(ec.conn)
	}
	if len(pipelined) > 0 {
		s.feed(ec, pipelined)
	}
}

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
		if ec.tornDown.Load() {
			return
		}
	}
	if r.Events&(epoll.Readable|epoll.PeerClosed|epoll.Error) != 0 {
		s.onReadable(ec)
	}
}

func (s *shard) onReadable(ec *engineConn) {
	pauses, reads := 0, 0
	var deadline int64
	for {
		n, err := syscall.Read(ec.fd, s.readBuf)
		if err != nil {
			switch err {
			case syscall.EAGAIN:
				if ec.lingering || !ec.parser.InMessage() {
					return
				}
				if pauses >= coalesceSpinBudget {
					return
				}
				if deadline == 0 {
					deadline = nanotime() + coalesceMaxNanos
				}
				if nanotime() >= deadline {
					return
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
			if ec.lingering {
				s.drainQueued(ec)
			}
			s.teardown(ec, io.EOF)
			return
		}
		if ec.lingering {
			continue
		}
		s.feed(ec, s.readBuf[:n])
		if ec.tornDown.Load() {
			return
		}
		if n < len(s.readBuf) && !ec.parser.InMessage() {
			return
		}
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

func (s *shard) feed(ec *engineConn, buf []byte) {
	if _, err := ec.parser.Parse(buf, ec); err != nil {
		s.handleParseErr(ec, err)
	}
}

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
		s.linger(ec)
	default:
		s.teardown(ec, err)
	}
}

func (s *shard) linger(ec *engineConn) {
	if ec.tornDown.Load() {
		return
	}
	ec.lingering = true
}

func (s *shard) onWritable(ec *engineConn) {
	ec.wmu.Lock()
	var failed error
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

func (s *shard) shutdownConns() {
	for _, ec := range s.conns {
		if ec == nil {
			continue
		}
		s.teardown(ec, errEngineShutdown)
	}
}

type engineConn struct {
	fd     int
	shard  *shard
	conn   *Conn
	parser *proto.Parser

	handler      Handler
	openHandler  OpenHandler
	closeHandler CloseHandler

	remoteAddr net.Addr
	localAddr  net.Addr

	lingering  bool
	closeCause error
	tornDown   atomic.Bool

	wmu           sync.Mutex
	wq            []byte
	woff          int
	epolloutArmed bool
	closed        bool

	wqLimit int
}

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
	return ec.handler.Handle(ec.conn, mt, data)
}

func (ec *engineConn) Control(op proto.Opcode, data []byte) error {
	if op == proto.Ping {
		return ec.conn.writeControl(frame.OpPong, data)
	}
	return nil
}

type engineNetConn struct {
	ec *engineConn
}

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
	if ec.wqLimit > 0 && len(ec.wq)-ec.woff > ec.wqLimit {
		s := ec.shard
		s.enqueue(func() { s.teardown(ec, errEngineSlowConsumer) })
		return 0, errEngineSlowConsumer
	}
	ec.wq = append(ec.wq, tail...)
	ec.armEpolloutLocked()
	return total, nil
}

func (w *engineNetConn) writeFrame(header, payload []byte) (int, error) {
	ec := w.ec
	ec.wmu.Lock()
	defer ec.wmu.Unlock()
	if ec.closed {
		return 0, errEngineConnClosed
	}
	total := len(header) + len(payload)
	hoff, poff := 0, 0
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
		if n < len(header) {
			hoff = n
		} else {
			poff = n - len(header)
			hoff = len(header)
		}
	}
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

func (ec *engineConn) armEpolloutLocked() {
	if ec.epolloutArmed || ec.closed {
		return
	}
	ec.epolloutArmed = true
	_ = ec.shard.poller.Mod(ec.fd, epoll.Readable|epoll.Writable)
}

func (w *engineNetConn) Read(p []byte) (int, error) { return 0, errEngineNoRead }

func (w *engineNetConn) Close() error {
	ec := w.ec
	if ec.tornDown.Load() {
		return nil
	}
	s := ec.shard
	s.enqueue(func() { s.teardown(ec, io.EOF) })
	return nil
}

func (w *engineNetConn) LocalAddr() net.Addr  { return w.ec.localAddr }
func (w *engineNetConn) RemoteAddr() net.Addr { return w.ec.remoteAddr }

func (w *engineNetConn) SetDeadline(t time.Time) error      { return errEngineDeadline }
func (w *engineNetConn) SetReadDeadline(t time.Time) error  { return errEngineDeadline }
func (w *engineNetConn) SetWriteDeadline(t time.Time) error { return errEngineDeadline }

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

func writeOnce(fd int, p []byte) (int, error) {
	for {
		n, err := syscall.Write(fd, p)
		if err == syscall.EINTR {
			continue
		}
		return n, err
	}
}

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
