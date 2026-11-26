//go:build linux

package maws

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/null-enjoyer/maws/internal/epoll"
)

const (
	// engineAcceptBurst bounds direct accepts between two listener Accept calls,
	// which observe the listener deadline
	engineAcceptBurst = 64
	// engineAcceptBackoffMax bounds the drains skipped after drains that found no connection
	engineAcceptBackoffMax = 16
	// engineHandshakeBudget bounds handshake events served per loop iteration
	engineHandshakeBudget = 16
	// engineHandshakeMinBuf is the first split-header buffer size
	engineHandshakeMinBuf = 4096
)

var errHandshakeIncomplete = errors.New("ws: handshake incomplete")

// admitStats counts admission sources. Diagnostic only.
type admitStats struct {
	listenerAccepts atomic.Uint64 // connections from ln.Accept handled on the loop
	directAccepts   atomic.Uint64 // connections from accept4
	emptyDrains     atomic.Uint64 // drains whose first accept4 found no connection
}

// nativeAcceptor admits connections of a *net.TCPListener on the Engine loops.
// Only the Serve goroutine writes its fields. Loops read options after handoff
// and use zones under zoneMu.
type nativeAcceptor struct {
	l   *engineListener
	raw syscall.RawConn // nil once direct accepts are disabled

	probed  bool
	options []acceptedOption // applied to every directly accepted socket
	verify  bool             // verify options on the next direct socket

	backoff, skip int

	// accept4 results, written by acceptFn inside raw.Control
	acceptFn    func(uintptr)
	checkFlags  bool
	blocking    bool
	acceptedFD  int
	acceptedSA  syscall.Sockaddr
	acceptedErr error

	zoneMu sync.Mutex
	zones  map[int]string
}

type acceptedOption struct{ level, name, value int }

var acceptedOptionKeys = [...]acceptedOption{
	{syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 0},
	{syscall.SOL_SOCKET, syscall.SO_KEEPALIVE, 0},
	{syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE, 0},
	{syscall.IPPROTO_TCP, syscall.TCP_KEEPINTVL, 0},
	{syscall.IPPROTO_TCP, syscall.TCP_KEEPCNT, 0},
}

// newNativeAcceptor returns nil unless ln is exactly a *net.TCPListener. Other
// listeners keep the goroutine handshake.
func newNativeAcceptor(l *engineListener) *nativeAcceptor {
	tl, ok := l.listener.(*net.TCPListener)
	if !ok {
		return nil
	}
	raw, err := tl.SyscallConn()
	if err != nil {
		return nil
	}
	a := &nativeAcceptor{l: l, raw: raw}
	a.acceptFn = a.accept4
	return a
}

// acceptedConn hands a connection from ln.Accept to its shard loop
func (a *nativeAcceptor) acceptedConn(c *net.TCPConn, deadline int64) {
	if !a.probed {
		a.probed = true
		if !a.probe(c) {
			a.raw = nil
		}
	}
	fd, err := epoll.DupConnFD(c)
	if err != nil {
		_ = c.Close()
		return
	}
	h := &engineHandshake{ln: a.l, fd: fd, conn: c, raddr: c.RemoteAddr(), laddr: c.LocalAddr(), deadline: deadline}
	s := a.l.engine.shards[fd%a.l.engine.nShards]
	s.admit.listenerAccepts.Add(1)
	a.handoff(s, h)
}

// drain accepts queued connections directly, up to engineAcceptBurst. It stops
// at the first unexpected result and leaves error reporting to ln.Accept.
func (a *nativeAcceptor) drain() {
	if a.raw == nil {
		return
	}
	if a.skip > 0 {
		a.skip--
		return
	}
	e := a.l.engine
	for i := 0; i < engineAcceptBurst; i++ {
		a.checkFlags = i == 0
		a.blocking = false
		a.acceptedErr = nil
		if err := a.raw.Control(a.acceptFn); err != nil {
			return
		}
		if a.blocking {
			// A blocking listener would park accept4 while holding the fd
			a.raw = nil
			return
		}
		if a.acceptedErr == syscall.EAGAIN {
			if i == 0 {
				e.shards[0].admit.emptyDrains.Add(1)
				a.backoff = min(max(1, 2*a.backoff), engineAcceptBackoffMax)
				a.skip = a.backoff
			}
			return
		}
		if a.acceptedErr != nil {
			return
		}
		a.backoff = 0
		fd := a.acceptedFD
		h := &engineHandshake{ln: a.l, fd: fd, peer: a.acceptedSA, native: true,
			deadline: nanotime() + int64(a.l.timeout)}
		a.acceptedSA = nil
		if a.verify {
			a.verify = false
			a.verifyOptions(fd)
			h.optionsSet = true
		}
		s := e.shards[fd%e.nShards]
		s.admit.directAccepts.Add(1)
		a.handoff(s, h)
	}
}

// accept4 runs inside raw.Control while the listener fd is pinned
func (a *nativeAcceptor) accept4(fd uintptr) {
	if a.checkFlags {
		fl, _, errno := syscall.Syscall(syscall.SYS_FCNTL, fd, syscall.F_GETFL, 0)
		if errno != 0 || fl&syscall.O_NONBLOCK == 0 {
			a.blocking = true
			return
		}
	}
	for {
		a.acceptedFD, a.acceptedSA, a.acceptedErr = syscall.Accept4(int(fd), syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC)
		if a.acceptedErr != syscall.EINTR && a.acceptedErr != syscall.ECONNABORTED {
			return
		}
	}
}

// handoff gives h to shard s. The listener WaitGroup counts it until the loop
// promotes or closes it.
func (a *nativeAcceptor) handoff(s *shard, h *engineHandshake) {
	l := a.l
	l.wg.Add(1)
	l.loopPending.Add(1)
	s.stopMu.Lock()
	if s.stopping.Load() {
		s.stopMu.Unlock()
		h.closeUnregistered()
		return
	}
	s.enqueue(func() { s.addHandshake(h) })
	s.stopMu.Unlock()
}

// probe records the options ln.Accept applied to c. Flags a directly accepted
// socket inherits from the listener are skipped. Keepalive timing is always set
// while keepalive is on, so sockets keep it under later sysctl changes.
func (a *nativeAcceptor) probe(c *net.TCPConn) bool {
	conn, ok := readAcceptedOptions(c)
	if !ok {
		return false
	}
	var inherited [len(acceptedOptionKeys)]int
	var sockErr error
	if err := a.raw.Control(func(fd uintptr) {
		for i, k := range acceptedOptionKeys {
			if inherited[i], sockErr = syscall.GetsockoptInt(int(fd), k.level, k.name); sockErr != nil {
				return
			}
		}
	}); err != nil || sockErr != nil {
		return false
	}
	keepAlive := conn[1].value != 0
	a.options = a.options[:0]
	for i, o := range conn {
		if o.value != inherited[i] || keepAlive && o.level == syscall.IPPROTO_TCP && o.name != syscall.TCP_NODELAY {
			a.options = append(a.options, o)
		}
	}
	a.verify = true
	return true
}

// verifyOptions applies the options to the first direct socket and compares
// the result with the probed connection. On a mismatch every option is set.
func (a *nativeAcceptor) verifyOptions(fd int) {
	want, ok := a.probedValues()
	if !ok {
		return
	}
	applyAcceptedOptions(fd, a.options)
	if got, ok := socketOptions(fd); ok && got == want {
		return
	}
	a.options = a.options[:0]
	for i, k := range acceptedOptionKeys {
		a.options = append(a.options, acceptedOption{k.level, k.name, want[i]})
	}
	applyAcceptedOptions(fd, a.options)
	if got, ok := socketOptions(fd); !ok || got != want {
		a.raw = nil
	}
}

// probedValues rebuilds the full probed option values from the inherited
// listener values and the recorded differences
func (a *nativeAcceptor) probedValues() ([len(acceptedOptionKeys)]int, bool) {
	var v [len(acceptedOptionKeys)]int
	var sockErr error
	if err := a.raw.Control(func(fd uintptr) {
		for i, k := range acceptedOptionKeys {
			if v[i], sockErr = syscall.GetsockoptInt(int(fd), k.level, k.name); sockErr != nil {
				return
			}
		}
	}); err != nil || sockErr != nil {
		return v, false
	}
	for _, o := range a.options {
		for i, k := range acceptedOptionKeys {
			if k.level == o.level && k.name == o.name {
				v[i] = o.value
			}
		}
	}
	return v, true
}

func readAcceptedOptions(c *net.TCPConn) ([len(acceptedOptionKeys)]acceptedOption, bool) {
	var out [len(acceptedOptionKeys)]acceptedOption
	raw, err := c.SyscallConn()
	if err != nil {
		return out, false
	}
	var values [len(acceptedOptionKeys)]int
	ok := false
	if err := raw.Control(func(fd uintptr) { values, ok = socketOptions(int(fd)) }); err != nil || !ok {
		return out, false
	}
	for i, k := range acceptedOptionKeys {
		out[i] = acceptedOption{k.level, k.name, values[i]}
	}
	return out, true
}

func socketOptions(fd int) ([len(acceptedOptionKeys)]int, bool) {
	var v [len(acceptedOptionKeys)]int
	for i, k := range acceptedOptionKeys {
		var err error
		if v[i], err = syscall.GetsockoptInt(fd, k.level, k.name); err != nil {
			return v, false
		}
	}
	return v, true
}

// applyAcceptedOptions ignores errors, as net.TCPListener.Accept does
func applyAcceptedOptions(fd int, options []acceptedOption) {
	for _, o := range options {
		_ = syscall.SetsockoptInt(fd, o.level, o.name, o.value)
	}
}

// tcpAddr converts like net.TCPConn addresses, with zone names cached per Serve
func (a *nativeAcceptor) tcpAddr(sa syscall.Sockaddr) net.Addr {
	switch sa := sa.(type) {
	case *syscall.SockaddrInet4:
		return &net.TCPAddr{IP: sa.Addr[0:], Port: sa.Port}
	case *syscall.SockaddrInet6:
		return &net.TCPAddr{IP: sa.Addr[0:], Port: sa.Port, Zone: a.zoneName(int(sa.ZoneId))}
	}
	return nil
}

func (a *nativeAcceptor) zoneName(index int) string {
	if index == 0 {
		return ""
	}
	a.zoneMu.Lock()
	defer a.zoneMu.Unlock()
	if name, ok := a.zones[index]; ok {
		return name
	}
	name := strconv.Itoa(index)
	if ifi, err := net.InterfaceByIndex(index); err == nil {
		name = ifi.Name
	}
	if a.zones == nil {
		a.zones = make(map[int]string)
	}
	a.zones[index] = name
	return name
}

// dropLoopHandshakes asks every loop to close this listener's pending
// handshakes. Serve then waits for them on wg.
func (l *engineListener) dropLoopHandshakes() {
	if l.admit == nil || l.loopPending.Load() == 0 {
		return
	}
	for _, s := range l.engine.shards {
		s.stopMu.Lock()
		// A stopping shard closes its handshakes in shutdownConns
		if !s.stopping.Load() {
			s.enqueue(func() { s.dropHandshakes(l) })
		}
		s.stopMu.Unlock()
	}
}

// engineHandshake is a connection whose opening handshake runs on its shard
// loop. Loop-owned after handoff.
type engineHandshake struct {
	ln       *engineListener
	fd       int
	deadline int64 // nanotime

	conn         net.Conn // ln.Accept original, closed once the dup is registered
	raddr, laddr net.Addr
	peer         syscall.Sockaddr // accept4 peer, converted on promotion
	native       bool
	optionsSet   bool

	scan handshakeScan
	buf  []byte // split header bytes, at most headerLimit+1
	resp []byte // unsent rejection

	prev, next *engineHandshake
	done       bool
}

// closeUnregistered releases a handshake no loop has taken
func (h *engineHandshake) closeUnregistered() {
	if h.conn != nil {
		_ = h.conn.Close()
	}
	_ = syscall.Close(h.fd)
	h.ln.loopPending.Add(-1)
	h.ln.wg.Done()
}

// addHandshake registers a handed-off handshake. Loop-only
func (s *shard) addHandshake(h *engineHandshake) {
	if h.conn != nil {
		_ = h.conn.Close()
		h.conn = nil
	}
	if s.stopping.Load() || h.ln.stopped.Load() {
		h.closeUnregistered()
		return
	}
	if h.native && !h.optionsSet {
		applyAcceptedOptions(h.fd, h.ln.admit.options)
	}
	if err := s.poller.Add(h.fd, epoll.Readable); err != nil {
		h.closeUnregistered()
		return
	}
	idx := h.fd / s.nShards
	if idx >= len(s.hs) {
		next := make([]*engineHandshake, max(idx+1, 2*len(s.hs)))
		copy(next, s.hs)
		s.hs = next
	}
	s.hs[idx] = h
	h.prev = s.hsTail
	if s.hsTail != nil {
		s.hsTail.next = h
	} else {
		s.hsHead = h
	}
	s.hsTail = h
	s.hsCount++
}

// detachHandshake removes h from the shard and releases its listener count
// exactly once. It does not close the fd. Loop-only
func (s *shard) detachHandshake(h *engineHandshake) bool {
	if h.done {
		return false
	}
	h.done = true
	s.hs[h.fd/s.nShards] = nil
	if h.prev != nil {
		h.prev.next = h.next
	} else {
		s.hsHead = h.next
	}
	if h.next != nil {
		h.next.prev = h.prev
	} else {
		s.hsTail = h.prev
	}
	h.prev, h.next = nil, nil
	h.buf, h.resp = nil, nil
	s.hsCount--
	h.ln.loopPending.Add(-1)
	h.ln.wg.Done()
	return true
}

// finishHandshake closes a pending handshake. Loop-only
func (s *shard) finishHandshake(h *engineHandshake) {
	if !s.detachHandshake(h) {
		return
	}
	_ = s.poller.Del(h.fd)
	_ = syscall.Close(h.fd)
}

// dropHandshakes closes the pending handshakes of l, or all if l is nil. Loop-only
func (s *shard) dropHandshakes(l *engineListener) {
	for h := s.hsHead; h != nil; {
		next := h.next
		if l == nil || h.ln == l {
			s.finishHandshake(h)
		}
		h = next
	}
}

// pollTimeout returns the epoll timeout for this iteration. Pending handshakes
// shorten it to the earliest deadline, rounded up to whole milliseconds.
func (s *shard) pollTimeout(spin int) int {
	if spin > 0 {
		return 0
	}
	if s.hsHead == nil {
		return enginePollTimeoutMs
	}
	ms := (s.hsHead.deadline - nanotime() + int64(time.Millisecond) - 1) / int64(time.Millisecond)
	if ms < 1 {
		return 1
	}
	if ms > enginePollTimeoutMs {
		return enginePollTimeoutMs
	}
	return int(ms)
}

// admitTick refills the handshake budget and closes expired handshakes. Loop-only
func (s *shard) admitTick() {
	s.hsBudget = engineHandshakeBudget
	if s.hsHead == nil {
		return
	}
	now := nanotime()
	for h := s.hsHead; h != nil && h.deadline <= now; h = s.hsHead {
		s.finishHandshake(h)
	}
}

// handshakeReady serves one readiness event of a pending handshake. Loop-only
func (s *shard) handshakeReady(r epoll.Ready) {
	idx := r.FD / s.nShards
	if idx < 0 || idx >= len(s.hs) || s.hs[idx] == nil || s.hsBudget <= 0 {
		// Level-triggered epoll reports a deferred handshake again
		return
	}
	s.hsBudget--
	h := s.hs[idx]
	defer func() {
		if rec := recover(); rec != nil {
			s.finishHandshake(h)
		}
	}()
	if h.resp != nil {
		s.flushRejection(h)
		return
	}
	s.readHandshake(h)
}

func (s *shard) readHandshake(h *engineHandshake) {
	limit := int(h.ln.headerLimit)
	var data []byte
	if h.buf == nil {
		n, err := readOnce(h.fd, s.readBuf)
		if err == syscall.EAGAIN {
			return
		}
		if err != nil {
			s.finishHandshake(h)
			return
		}
		data = s.readBuf[:n]
		s.advanceHandshake(h, data, limit, n == 0)
		return
	}
	// Split header: read at most the remaining limit into the handshake buffer
	if len(h.buf) == cap(h.buf) {
		next := make([]byte, len(h.buf), min(limit+1, 2*cap(h.buf)))
		copy(next, h.buf)
		h.buf = next
	}
	n, err := readOnce(h.fd, h.buf[len(h.buf):cap(h.buf)])
	if err == syscall.EAGAIN {
		return
	}
	if err != nil {
		s.finishHandshake(h)
		return
	}
	h.buf = h.buf[:len(h.buf)+n]
	s.advanceHandshake(h, h.buf, limit, n == 0)
}

func (s *shard) advanceHandshake(h *engineHandshake, data []byte, limit int, eof bool) {
	switch v, req, consumed := h.scan.advance(data, limit, eof); v {
	case handshakeMore:
		if h.buf == nil {
			h.buf = make([]byte, len(data), min(limit+1, max(engineHandshakeMinBuf, 2*len(data))))
			copy(h.buf, data)
		}
	case handshakeTooLarge:
		s.rejectHandshake(h, rejectHeadersTooLarge)
	case handshakeInvalid:
		s.rejectHandshake(h, rejectInvalidRequest)
	case handshakeRequest:
		w := s.handshakeWriter()
		_, _, subprotocol, compressed, err := s.e.answerHandshake(w, req)
		if err != nil {
			s.writeRejection(h, s.hsOut.b)
			return
		}
		s.promoteHandshake(h, s.hsOut.b, subprotocol, compressed, data[consumed:])
	}
}

// handshakeWriter returns the shard's response scratch, reset. Loop-only
func (s *shard) handshakeWriter() *engineHandshakeResponse {
	s.hsOut.b = s.hsOut.b[:0]
	s.hsResp = engineHandshakeResponse{conn: &s.hsOut}
	return &s.hsResp
}

func (s *shard) rejectHandshake(h *engineHandshake, reject func(http.ResponseWriter)) {
	reject(s.handshakeWriter())
	s.writeRejection(h, s.hsOut.b)
}

// writeRejection sends an error response, then closes. A partial write keeps
// the handshake until the rest drains or its deadline passes. Loop-only
func (s *shard) writeRejection(h *engineHandshake, resp []byte) {
	n, err := writeOnce(h.fd, resp)
	if err != nil && err != syscall.EAGAIN {
		s.finishHandshake(h)
		return
	}
	n = max(n, 0)
	if n >= len(resp) {
		s.finishHandshake(h)
		return
	}
	h.buf = nil
	h.resp = append([]byte(nil), resp[n:]...)
	if s.poller.Mod(h.fd, epoll.Writable) != nil {
		s.finishHandshake(h)
	}
}

func (s *shard) flushRejection(h *engineHandshake) {
	n, err := writeOnce(h.fd, h.resp)
	if err == syscall.EAGAIN {
		return
	}
	if err != nil || n >= len(h.resp) {
		s.finishHandshake(h)
		return
	}
	h.resp = h.resp[max(n, 0):]
}

// promoteHandshake writes the 101 and turns h into an established connection
// on the same fd and epoll registration. Loop-only
func (s *shard) promoteHandshake(h *engineHandshake, resp []byte, subprotocol string, compressed bool, pipelined []byte) {
	if h.ln.stopped.Load() || s.e.closed.Load() || nanotime() >= h.deadline {
		s.finishHandshake(h)
		return
	}
	n, err := writeOnce(h.fd, resp)
	if err != nil && err != syscall.EAGAIN {
		s.finishHandshake(h)
		return
	}
	n = max(n, 0)
	raddr, laddr := h.raddr, h.laddr
	if h.native {
		a := h.ln.admit
		raddr = a.tcpAddr(h.peer)
		if sa, err := syscall.Getsockname(h.fd); err == nil {
			laddr = a.tcpAddr(sa)
		}
	}
	ec := &engineConn{
		fd:          h.fd,
		shard:       s,
		remoteAddr:  raddr,
		localAddr:   laddr,
		subprotocol: subprotocol,
		deflate:     compressed,
	}
	s.detachHandshake(h)
	if n < len(resp) {
		ec.wmu.Lock()
		ec.wq = append(ec.wq, resp[n:]...)
		ec.armEpolloutLocked()
		ec.wmu.Unlock()
	}
	s.setConn(ec)
	atomic.AddInt64(&s.count, 1)
	defer func() {
		if r := recover(); r != nil {
			s.teardown(ec, fmt.Errorf("ws: handler panic: %v", r))
		}
	}()
	if oh := s.e.openHandler; oh != nil {
		oh.HandleOpen(ec.connOf())
	}
	if len(pipelined) > 0 {
		s.feed(ec, pipelined)
	}
}

func readOnce(fd int, p []byte) (int, error) {
	for {
		n, err := syscall.Read(fd, p)
		if err == syscall.EINTR {
			continue
		}
		return n, err
	}
}

// handshakeBuffer collects loop-side response bytes. Only Write is used.
type handshakeBuffer struct{ b []byte }

func (b *handshakeBuffer) Write(p []byte) (int, error) {
	b.b = append(b.b, p...)
	return len(p), nil
}

func (b *handshakeBuffer) Read([]byte) (int, error)         { return 0, io.EOF }
func (b *handshakeBuffer) Close() error                     { return nil }
func (b *handshakeBuffer) LocalAddr() net.Addr              { return nil }
func (b *handshakeBuffer) RemoteAddr() net.Addr             { return nil }
func (b *handshakeBuffer) SetDeadline(time.Time) error      { return nil }
func (b *handshakeBuffer) SetReadDeadline(time.Time) error  { return nil }
func (b *handshakeBuffer) SetWriteDeadline(time.Time) error { return nil }

type handshakeVerdict uint8

const (
	handshakeMore handshakeVerdict = iota
	handshakeRequest
	handshakeTooLarge
	handshakeInvalid
)

// handshakeScan finds the end of an HTTP request header with the line rules of
// net/textproto: a line ends at '\n', one preceding '\r' is dropped, and an
// empty line after the request line ends the header.
type handshakeScan struct {
	scanned   int
	lines     int
	lineStart int
	lineEnd   int // end of the last complete line
	firstEnd  int // end of the request line
	closedEnd int // end of the last header line known not to continue
	headerEnd int
	tried     int // lineEnd at the last parse attempt
}

// advance classifies the bytes received so far. A header ending past limit,
// or no header end within limit+1 bytes, is too large unless the lines within
// the limit already fail to parse. A parse attempt can report an error in
// complete lines before the header ends. Attempts happen when the request line
// ends and whenever the complete lines double, so total parse work stays linear.
// A malformed line seen between attempts is reported at the next attempt, at
// the limit or at EOF. A peer that stalls first is closed at the deadline.
func (p *handshakeScan) advance(data []byte, limit int, eof bool) (handshakeVerdict, *http.Request, int) {
	window := data
	if len(window) > limit+1 {
		window = window[:limit+1]
	}
	p.scan(window)
	if p.headerEnd > 0 {
		if p.headerEnd > limit {
			return handshakeTooLarge, nil, 0
		}
		req, err := readHandshakeRequest(data[:p.headerEnd], io.EOF)
		if err != nil {
			return handshakeInvalid, nil, 0
		}
		return handshakeRequest, req, p.headerEnd
	}
	full := len(window) > limit
	// Attempt over the request line and the header lines whose next line has
	// started without SP or HT, as net/textproto needs that byte to finish a line
	end := p.closedEnd
	if p.lineEnd < len(data) && !isSpaceOrTab(data[p.lineEnd]) {
		end = p.lineEnd
	}
	if end > limit {
		// A line ending past the limit is too large, whatever it holds
		end = p.closedEnd
	}
	if end > limit {
		end = 0
	}
	if p.firstEnd <= limit {
		end = max(end, p.firstEnd)
	}
	if end > p.tried && (full || eof || p.tried == 0 || end >= 2*p.tried) {
		p.tried = end
		if _, err := readHandshakeRequest(data[:end], errHandshakeIncomplete); !errors.Is(err, errHandshakeIncomplete) {
			return handshakeInvalid, nil, 0
		}
	}
	switch {
	case full:
		return handshakeTooLarge, nil, 0
	case eof:
		return handshakeInvalid, nil, 0
	}
	return handshakeMore, nil, 0
}

func (p *handshakeScan) scan(data []byte) {
	for p.scanned < len(data) {
		i := bytes.IndexByte(data[p.scanned:], '\n')
		if i < 0 {
			p.scanned = len(data)
			return
		}
		end := p.scanned + i
		line := data[p.lineStart:end]
		if n := len(line); n > 0 && line[n-1] == '\r' {
			line = line[:n-1]
		}
		if p.lines > 0 && !isSpaceOrTab(data[p.lineStart]) {
			// A line not starting with SP or HT closes the previous header line
			p.closedEnd = p.lineStart
		}
		p.scanned = end + 1
		p.lineStart = end + 1
		p.lineEnd = end + 1
		p.lines++
		if p.lines == 1 {
			p.firstEnd = end + 1
		}
		if len(line) == 0 && p.lines > 1 {
			p.headerEnd = end + 1
			return
		}
	}
}

func isSpaceOrTab(c byte) bool { return c == ' ' || c == '\t' }

// readHandshakeRequest parses data, then reports end as the reader error
func readHandshakeRequest(data []byte, end error) (*http.Request, error) {
	br := engineHandshakeReaders.Get().(*bufio.Reader)
	src := &handshakeSource{b: data, end: end}
	br.Reset(src)
	defer func() {
		br.Reset(nil)
		engineHandshakeReaders.Put(br)
	}()
	return http.ReadRequest(br)
}

type handshakeSource struct {
	b   []byte
	end error
}

func (r *handshakeSource) Read(p []byte) (int, error) {
	if len(r.b) == 0 {
		return 0, r.end
	}
	n := copy(p, r.b)
	r.b = r.b[n:]
	return n, nil
}
