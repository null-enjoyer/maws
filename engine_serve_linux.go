//go:build linux

package maws

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	engineHeaderLimit      = 64 << 10
	engineHandshakeTimeout = 5 * time.Second
)

var engineHandshakeReaders = sync.Pool{New: func() any {
	return bufio.NewReaderSize(nil, 4096)
}}

// Serve accepts WebSocket upgrades on any path of a dedicated plaintext TCP listener.
// It accepts bodyless HTTP/1.1 origin-form requests with a 64 KiB header limit
// and a five-second handshake deadline from admission.
//
// Serve always closes ln and its pending handshakes before returning. Established
// WebSockets stay with the Engine until they or the Engine close. [Engine.Close]
// stops Serve with an error matching [net.ErrClosed]. If Accept returns a
// connection other than *net.TCPConn, Serve returns an error matching
// [errors.ErrUnsupported].
//
// When ln is a *net.TCPListener, Serve also accepts queued connections directly
// and performs handshakes on the Engine loops. A listener deadline or error is
// then observed after at most 64 further accepts, and handshakes still pending
// when Serve stops are closed without upgrading. Accepted sockets get the
// TCP_NODELAY and keepalive settings of [net.TCPListener.Accept]. Keepalive
// values left at the OS default are fixed when Serve accepts its first
// connection. Serve returns only after the Engine loops close its pending
// handshakes, so callbacks must not block waiting for Serve to return.
func (e *Engine) Serve(ln net.Listener) error {
	return e.serveListener(ln, engineHeaderLimit, engineHandshakeTimeout)
}

type engineListener struct {
	listener    net.Listener
	engine      *Engine
	headerLimit int64
	timeout     time.Duration
	mu          sync.Mutex
	closeOnce   sync.Once
	pending     map[net.Conn]struct{} // nil once admission stops
	wg          sync.WaitGroup
	done        chan struct{}

	// stopped is set once admission ends. Loops never promote its handshakes after that.
	stopped     atomic.Bool
	loopPending atomic.Int64 // handshakes owned by Engine loops
	admit       *nativeAcceptor
}

func (e *Engine) serveListener(ln net.Listener, headerLimit int64, timeout time.Duration) error {
	s := &engineListener{listener: ln, engine: e, headerLimit: headerLimit, timeout: timeout,
		pending: make(map[net.Conn]struct{}), done: make(chan struct{})}
	defer func() {
		s.close()
		s.dropLoopHandshakes()
		s.wg.Wait()
		e.listenerMu.Lock()
		delete(e.listeners, s)
		close(s.done)
		e.listenerMu.Unlock()
	}()
	e.listenerMu.Lock()
	if e.closed.Load() {
		e.listenerMu.Unlock()
		return net.ErrClosed
	}
	if e.listeners == nil {
		e.listeners = make(map[*engineListener]struct{})
	}
	e.listeners[s] = struct{}{}
	e.listenerMu.Unlock()
	s.admit = newNativeAcceptor(s)
	for {
		c, err := ln.Accept()
		if err != nil {
			s.stopped.Store(true)
			if e.closed.Load() {
				return net.ErrClosed
			}
			return err
		}
		tc, ok := c.(*net.TCPConn)
		if !ok {
			_ = c.Close()
			return fmt.Errorf("maws: Engine.Serve requires *net.TCPConn, got %T: %w", c, errors.ErrUnsupported)
		}
		if s.admit != nil {
			if s.stopped.Load() {
				_ = c.Close()
				return net.ErrClosed
			}
			s.admit.acceptedConn(tc, nanotime()+int64(timeout))
			s.admit.drain()
			continue
		}
		deadline := time.Now().Add(timeout)
		s.mu.Lock()
		if s.pending == nil {
			s.mu.Unlock()
			_ = c.Close()
			return net.ErrClosed
		}
		s.pending[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.handshake(c, deadline)
	}
}

func (e *Engine) closeListeners() {
	e.listenerMu.Lock()
	listeners := make([]*engineListener, 0, len(e.listeners))
	for s := range e.listeners {
		listeners = append(listeners, s)
	}
	e.listenerMu.Unlock()
	for _, s := range listeners {
		s.close()
	}
	for _, s := range listeners {
		<-s.done
	}
}

func (s *engineListener) close() {
	s.closeOnce.Do(func() {
		s.stopped.Store(true)
		s.mu.Lock()
		pending := s.pending
		s.pending = nil
		s.mu.Unlock()
		_ = s.listener.Close()
		for c := range pending {
			_ = c.Close()
		}
	})
}

func (s *engineListener) handshake(c net.Conn, deadline time.Time) {
	transferred := false
	defer func() {
		if !transferred {
			_ = c.Close()
		}
		s.mu.Lock()
		delete(s.pending, c)
		s.mu.Unlock()
		s.wg.Done()
	}()
	if err := c.SetDeadline(deadline); err != nil {
		return
	}
	limited := &io.LimitedReader{R: c, N: s.headerLimit + 1}
	br := engineHandshakeReaders.Get().(*bufio.Reader)
	br.Reset(limited)
	defer func() {
		br.Reset(nil)
		engineHandshakeReaders.Put(br)
	}()
	w := &engineHandshakeResponse{conn: c, reader: br}
	r, err := http.ReadRequest(br)
	consumed := s.headerLimit + 1 - limited.N - int64(br.Buffered())
	if consumed > s.headerLimit || (err != nil && limited.N == 0) {
		rejectHeadersTooLarge(w)
		return
	}
	if err != nil {
		rejectInvalidRequest(w)
		return
	}
	nc, reader, subprotocol, compressed, err := s.engine.answerHandshake(w, r)
	if err != nil {
		return
	}
	_ = s.engine.register(nc, reader, subprotocol, compressed)
	transferred = true
}

var errEngineHandshakeRejected = errors.New("ws: engine handshake rejected")

func rejectHeadersTooLarge(w http.ResponseWriter) {
	http.Error(w, "request headers too large", http.StatusRequestHeaderFieldsTooLarge)
}

func rejectInvalidRequest(w http.ResponseWriter) {
	http.Error(w, "invalid HTTP request", http.StatusBadRequest)
}

// answerHandshake validates a parsed request and writes the response through w
func (e *Engine) answerHandshake(w *engineHandshakeResponse, r *http.Request) (net.Conn, *bufio.Reader, string, bool, error) {
	if r.ProtoMajor != 1 || r.ProtoMinor != 1 || !strings.HasPrefix(r.RequestURI, "/") || r.URL.IsAbs() || r.ContentLength != 0 || len(r.TransferEncoding) != 0 || !validEngineRequestHeaders(r) {
		http.Error(w, "expected bodyless HTTP/1.1 request", http.StatusBadRequest)
		return nil, nil, "", false, errEngineHandshakeRejected
	}
	if len(r.Header.Values("Expect")) != 0 {
		http.Error(w, "expectations are unsupported", http.StatusExpectationFailed)
		return nil, nil, "", false, errEngineHandshakeRejected
	}
	if e.closed.Load() {
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return nil, nil, "", false, errEngineHandshakeRejected
	}
	return e.upgrader.handshake(w, r)
}

func validEngineRequestHeaders(r *http.Request) bool {
	if r.Host == "" {
		return false
	}
	for i := 0; i < len(r.Host); i++ {
		c := r.Host[i]
		if !asciiLetterOrDigit(c) && strings.IndexByte("!$%&'()*+,-.:;=[]_~", c) < 0 {
			return false
		}
	}
	for k, values := range r.Header {
		if k == "" {
			return false
		}
		for i := 0; i < len(k); i++ {
			c := k[i]
			if !asciiLetterOrDigit(c) && strings.IndexByte("!#$%&'*+-.^_`|~", c) < 0 {
				return false
			}
		}
		for _, v := range values {
			for i := 0; i < len(v); i++ {
				if (v[i] < 32 && v[i] != '\t') || v[i] == 127 {
					return false
				}
			}
		}
	}
	return true
}

func asciiLetterOrDigit(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

type engineHandshakeResponse struct {
	conn        net.Conn
	reader      *bufio.Reader
	header      http.Header
	wroteHeader bool
}

func (w *engineHandshakeResponse) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *engineHandshakeResponse) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	_, _ = fmt.Fprintf(w.conn, "HTTP/1.1 %d %s\r\nConnection: close\r\n", status, http.StatusText(status))
	_ = w.header.Write(w.conn)
	_, _ = io.WriteString(w.conn, "\r\n")
}

func (w *engineHandshakeResponse) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.conn.Write(p)
}

func (w *engineHandshakeResponse) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, &bufio.ReadWriter{Reader: w.reader}, nil
}
