//go:build linux

package maws

import (
	"io"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// lazyConnState is a snapshot of one engineConn's lazily-built fields.
type lazyConnState struct {
	parserNil bool
	connNil   bool
}

// snapshotEngineConns collects, on each shard's own loop goroutine, whether
// every live connection has materialized its parser and public Conn. Running
// the inspection on the loop avoids racing with loop-owned lazy initialization.
// The wait is bounded: a task enqueued to a stopped loop never runs, so a
// snapshot taken during Engine shutdown fails fast instead of hanging.
func snapshotEngineConns(t *testing.T, e *Engine) []lazyConnState {
	t.Helper()
	var (
		mu  sync.Mutex
		out []lazyConnState
		wg  sync.WaitGroup
	)
	for _, s := range e.shards {
		s := s
		wg.Add(1)
		s.enqueue(func() {
			defer wg.Done()
			mu.Lock()
			defer mu.Unlock()
			for _, ec := range s.conns {
				if ec != nil {
					out = append(out, lazyConnState{parserNil: ec.parser == nil, connNil: ec.conn == nil})
				}
			}
		})
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshotEngineConns: shard loops did not run inspection within 5s (engine stopping?)")
	}
	return out
}

// waitEngineCount polls until the engine reports want live connections.
func waitEngineCount(t *testing.T, e *Engine, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for e.Count() != want {
		if time.Now().After(deadline) {
			t.Fatalf("Count() = %d, want %d after 5s", e.Count(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestEngineLazyStateIdleConn pins the idle-memory mechanism: a registered
// connection that has not sent a single byte must not have allocated its
// proto.Parser or its public *Conn wrapper (the handler implements neither
// OpenHandler nor CloseHandler), and both must materialize once the first
// inbound frame arrives.
func TestEngineLazyStateIdleConn(t *testing.T) {
	eng, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	conn := dialRawWS(t, srv.URL)
	waitEngineCount(t, eng, 1)

	states := snapshotEngineConns(t, eng)
	if len(states) != 1 {
		t.Fatalf("snapshot found %d conns, want 1", len(states))
	}
	if !states[0].parserNil || !states[0].connNil {
		t.Fatalf("idle conn materialized lazy state: parserNil=%v connNil=%v, want both true",
			states[0].parserNil, states[0].connNil)
	}

	// A ping forces a feed (builds the parser) and a pong reply (builds the
	// Conn). Wait for the pong so the dispatch has definitely run.
	if _, err := conn.Write(frameBytes(true, frame.OpPing, true, []byte("p"))); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	pong := make([]byte, 3) // unmasked pong: 2-byte header + 1-byte payload
	if _, err := io.ReadFull(conn, pong); err != nil {
		t.Fatalf("read pong: %v", err)
	}
	if op := frame.Opcode(pong[0] & 0x0f); op != frame.OpPong {
		t.Fatalf("reply opcode = %v, want pong", op)
	}

	states = snapshotEngineConns(t, eng)
	if len(states) != 1 {
		t.Fatalf("snapshot found %d conns, want 1", len(states))
	}
	if states[0].parserNil || states[0].connNil {
		t.Fatalf("after first frame lazy state missing: parserNil=%v connNil=%v, want both false",
			states[0].parserNil, states[0].connNil)
	}
}

// lazyCloseHandler implements only Handler and CloseHandler, so the public
// Conn is never built before teardown for a connection that sends nothing.
type lazyCloseHandler struct {
	closed chan *Conn
}

func (h *lazyCloseHandler) Handle(c *Conn, mt MessageType, data []byte) error { return nil }
func (h *lazyCloseHandler) HandleClose(c *Conn, err error)                    { h.closed <- c }

// TestEngineLazyConnCloseHandlerZeroMessages pins the teardown dispatch path,
// the one lazy site no other gate exercises: a connection that is opened and
// closed without a single message must still hand HandleClose a non-nil *Conn.
func TestEngineLazyConnCloseHandlerZeroMessages(t *testing.T) {
	h := &lazyCloseHandler{closed: make(chan *Conn, 1)}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	conn := dialRawWS(t, srv.URL)
	waitEngineCount(t, eng, 1)
	_ = conn.Close()

	select {
	case c := <-h.closed:
		if c == nil {
			t.Fatal("HandleClose received a nil *Conn for a zero-message connection")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HandleClose not called within 5s")
	}
}

// identityHandler records the *Conn each callback receives.
type identityHandler struct {
	open   chan *Conn
	msg    chan *Conn
	closed chan *Conn
}

func (h *identityHandler) HandleOpen(c *Conn) { h.open <- c }
func (h *identityHandler) Handle(c *Conn, mt MessageType, data []byte) error {
	h.msg <- c
	return nil
}
func (h *identityHandler) HandleClose(c *Conn, err error) { h.closed <- c }

func recvConn(t *testing.T, ch chan *Conn, site string) *Conn {
	t.Helper()
	select {
	case c := <-ch:
		return c
	case <-time.After(5 * time.Second):
		t.Fatalf("%s not called within 5s", site)
		return nil
	}
}

// TestEngineLazyConnPointerIdentity pins Conn identity for hub-style apps: a
// handler implementing OpenHandler/Handler/CloseHandler must see the same
// *Conn pointer across HandleOpen, Handle and HandleClose, so the wrapper can
// be used as a map key.
func TestEngineLazyConnPointerIdentity(t *testing.T) {
	h := &identityHandler{
		open:   make(chan *Conn, 1),
		msg:    make(chan *Conn, 1),
		closed: make(chan *Conn, 1),
	}
	eng, err := NewEngine(h, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	client, _ := dialWS(t, srv.URL)
	c0 := recvConn(t, h.open, "HandleOpen")
	if c0 == nil {
		t.Fatal("HandleOpen received a nil *Conn")
	}
	if err := client.WriteMessage(Binary, []byte("x")); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}
	c1 := recvConn(t, h.msg, "Handle")
	_ = client.NetConn().Close()
	c2 := recvConn(t, h.closed, "HandleClose")
	if c1 != c0 || c2 != c0 {
		t.Fatalf("Conn identity not stable across callbacks: open=%p handle=%p close=%p", c0, c1, c2)
	}
}
