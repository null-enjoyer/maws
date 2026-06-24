//go:build linux

package ws

// Regression test for the read-coalescing DoS (perf/beat-gws-64k-plus10): the
// onReadable spin-reread must NOT let a slow/malicious peer monopolize the shard
// loop goroutine. The original coalescing change bounded only CONSECUTIVE idle
// pauses and reset that budget on ANY read progress, so a peer that opened a
// fragmented data message (FIN=0, leaving Parser.InMessage() true) and then
// dribbled bytes / interleaved tiny pings re-armed the budget on every scrap and
// held onReadable forever — starving every other connection on the shard.
//
// The fix bounds the TOTAL coalescing work per onReadable by a pause budget AND a
// wall-clock deadline, neither reset by progress, so onReadable always returns and
// the level-triggered fd is re-dispatched fairly. This test reproduces the attack
// and asserts a co-located victim is still serviced. It MONOPOLIZES (times out)
// against the pre-fix code and PASSES against the fixed code.

import (
	"bufio"
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
)

// echoEngineHandler echoes every inbound data message straight back.
type echoEngineHandler struct{}

func (echoEngineHandler) Handle(c *Conn, mt MessageType, data []byte) error {
	return c.WriteMessage(mt, data)
}

// dialRawWS performs a client WebSocket handshake against the engine's HTTP
// handler and returns the RAW net.Conn so the caller can craft frames by hand
// (fragmented opens, ping floods). It does not wrap the conn in a *Conn.
func dialRawWS(t *testing.T, rawURL string) net.Conn {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		// Each tiny write becomes its own segment, so the server sees the
		// momentary-drain (short read / EAGAIN) gaps that engage the coalescing path
		// — exactly the regime the attack exploits.
		_ = tc.SetNoDelay(true)
	}
	key, err := httphead.GenerateKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	req := "GET / HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write handshake: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read handshake response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("handshake status = %d, want 101", resp.StatusCode)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestEngineCoalesceDoesNotMonopolizeShard reproduces the read-coalescing DoS and
// asserts a victim connection co-located on the same shard is still serviced while
// an attacker dribbles a never-completing fragmented message + ping flood.
//
// Workers:1 forces nShards==1 so the attacker (A) and victim (B) are GUARANTEED to
// share the one shard loop goroutine — the worst case the DoS targets (forcing a
// specific fd%nShards is otherwise non-deterministic; a single shard pins both to
// the same loop). SpinBudget:-1 disables the orthogonal loop-level busy-poll so the
// test isolates the onReadable coalescing path.
func TestEngineCoalesceDoesNotMonopolizeShard(t *testing.T) {
	eng, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	// --- Attacker A: open a fragmented binary message (FIN=0), then flood pings. ---
	aConn := dialRawWS(t, srv.URL)
	// A non-FIN binary data frame sets the parser's msgType, so InMessage() stays
	// true until a FIN frame that never arrives — the gate the coalescing loop uses.
	if _, err := aConn.Write(frameBytes(false, frame.OpBinary, true, []byte("x"))); err != nil {
		t.Fatalf("A open frame: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Drain A's socket: the server answers every ping with a pong. If A never read,
	// the server's per-conn write queue would grow and eventually trip the
	// slow-consumer teardown, ending the attack and masking the bug. A real attacker
	// reads too, so draining keeps the reproduction faithful and stable.
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, 8192)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = aConn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			if _, rerr := aConn.Read(buf); rerr != nil {
				if ne, ok := rerr.(net.Error); ok && ne.Timeout() {
					continue
				}
				return
			}
		}
	}()

	// Flood tiny pings: control frames keep msgType set (InMessage() true) and never
	// advance msgCount, so neither the FIN nor the ReadLimit ever ends the message.
	// Under the pre-fix code each ping reset the coalescing budget and onReadable
	// never returned.
	ping := frameBytes(true, frame.OpPing, true, nil)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, werr := aConn.Write(ping); werr != nil {
				return
			}
		}
	}()

	// Let the flood get the shard loop spinning inside onReadable(A) before B joins.
	time.Sleep(20 * time.Millisecond)

	// --- Victim B: a normal complete echo that must round-trip despite A's flood. ---
	bClient, _ := dialWS(t, srv.URL)
	payload := []byte("hello-from-B")
	if err := bClient.WriteMessage(Binary, payload); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("B WriteMessage: %v", err)
	}

	type readRes struct {
		data []byte
		err  error
	}
	done := make(chan readRes, 1)
	go func() {
		_, data, rerr := bClient.ReadMessage()
		done <- readRes{append([]byte(nil), data...), rerr}
	}()

	// With the fix B is serviced within microseconds-to-milliseconds; the generous
	// 2s ceiling fails loudly only if A has actually monopolized the shard (the DoS).
	select {
	case r := <-done:
		close(stop)
		wg.Wait()
		if r.err != nil {
			t.Fatalf("B ReadMessage failed while A flooded pings: %v", r.err)
		}
		if !bytes.Equal(r.data, payload) {
			t.Fatalf("B echo = %q, want %q", r.data, payload)
		}
	case <-time.After(2 * time.Second):
		close(stop)
		wg.Wait()
		t.Fatal("victim B received no echo within 2s while attacker A dribbled a fragmented message + ping flood: " +
			"the shard loop is monopolized in onReadable (read-coalescing DoS regression)")
	}
}
