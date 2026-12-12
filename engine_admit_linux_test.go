//go:build linux

package maws

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

type admitOpenRecord struct {
	local, remote net.Addr
	options       [len(acceptedOptionKeys)]int
}

type admitOpenHandler struct {
	echoEngineHandler
	opened chan admitOpenRecord
}

func (h *admitOpenHandler) HandleOpen(c *Conn) {
	ec := c.NetConn().(*engineConn)
	opts, _ := socketOptions(ec.fd)
	h.opened <- admitOpenRecord{ec.LocalAddr(), ec.RemoteAddr(), opts}
}

func goAcceptedOptions(t *testing.T, lc net.ListenConfig, network, address, dial string) ([len(acceptedOptionKeys)]int, *net.TCPAddr, *net.TCPAddr) {
	t.Helper()
	ln, err := lc.Listen(context.Background(), network, address)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	c, err := net.Dial("tcp", net.JoinHostPort(dial, port))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	sc, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	opts, ok := readAcceptedOptions(sc.(*net.TCPConn))
	if !ok {
		t.Fatal("read options")
	}
	var v [len(acceptedOptionKeys)]int
	for i, o := range opts {
		v[i] = o.value
	}
	return v, sc.LocalAddr().(*net.TCPAddr), sc.RemoteAddr().(*net.TCPAddr)
}

func TestEngineServeDirectOptionsAndAddresses(t *testing.T) {
	configs := []struct {
		name string
		lc   net.ListenConfig
	}{
		{"default", net.ListenConfig{}},
		{"keepalive-off", net.ListenConfig{KeepAlive: -1}},
		{"keepalive-7s", net.ListenConfig{KeepAlive: 7 * time.Second}},
		{"config", net.ListenConfig{KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 3 * time.Second, Interval: -1, Count: 4}}},
		{"config-default-idle", net.ListenConfig{KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: -1, Interval: 7 * time.Second}}},
	}
	networks := []struct{ network, address, dial string }{
		{"tcp4", "127.0.0.1:0", "127.0.0.1"},
		{"tcp6", "[::1]:0", "::1"},
		{"tcp", "[::]:0", "127.0.0.1"},
	}
	for _, nw := range networks {
		for _, cfg := range configs {
			t.Run(nw.network+"/"+nw.address+"/"+cfg.name, func(t *testing.T) {
				wantOpts, refLocal, refRemote := goAcceptedOptions(t, cfg.lc, nw.network, nw.address, nw.dial)
				ln, err := cfg.lc.Listen(context.Background(), nw.network, nw.address)
				if err != nil {
					if nw.network != "tcp4" {
						t.Skipf("%s unavailable: %v", nw.network, err)
					}
					t.Fatal(err)
				}
				h := &admitOpenHandler{opened: make(chan admitOpenRecord, 4)}
				e, err := NewEngine(h, EngineOptions{Workers: 2, SpinBudget: -1})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				_, port, _ := net.SplitHostPort(ln.Addr().String())
				addr := net.JoinHostPort(nw.dial, port)
				warm := directTestDial(t, addr)
				// The first direct socket is configured by the Serve goroutine,
				// later ones by their loops
				peers := []net.Conn{directTestDial(t, addr), directTestDial(t, addr), directTestDial(t, addr)}
				go func() { _ = e.Serve(ln) }()
				waitAdmitCounts(t, e, 1, uint64(len(peers)))
				_ = warm.Close()
				for i, peer := range peers {
					_ = upgradeTestClient(t, peer, addr)
					var got admitOpenRecord
					select {
					case got = <-h.opened:
					case <-time.After(2 * time.Second):
						t.Fatal("open callback missing")
					}
					if got.options != wantOpts {
						t.Fatalf("peer %d socket options %v, ln.Accept gives %v", i, got.options, wantOpts)
					}
					local, ok1 := got.local.(*net.TCPAddr)
					remote, ok2 := got.remote.(*net.TCPAddr)
					if !ok1 || !ok2 {
						t.Fatalf("address types %T %T", got.local, got.remote)
					}
					if local.String() != peer.RemoteAddr().String() || remote.String() != peer.LocalAddr().String() {
						t.Fatalf("addresses %v %v, peer sees %v %v", local, remote, peer.RemoteAddr(), peer.LocalAddr())
					}
					if len(local.IP) != len(refLocal.IP) || len(remote.IP) != len(refRemote.IP) || local.Zone != refLocal.Zone || remote.Zone != refRemote.Zone {
						t.Fatalf("address form %#v %#v, ln.Accept gives %#v %#v", local, remote, refLocal, refRemote)
					}
				}
			})
		}
	}
}

func waitAdmitCounts(t *testing.T, e *Engine, listener, direct uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		l, d, _ := admitCounts(e)
		if l >= listener && d >= direct {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("admission counts listener %d direct %d, want %d %d", l, d, listener, direct)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestEngineServeHeaderBoundaries(t *testing.T) {
	forAdmitModes(t, func(t *testing.T, m admitMode) {
		const limit = 1024
		cases := []struct {
			size      int
			status    int
			byteWrite bool
		}{
			{limit - 1, 101, false}, {limit, 101, false}, {limit + 1, 431, false},
			{limit - 1, 101, true}, {limit, 101, true}, {limit + 1, 431, true},
		}
		a := newAdmitTest(t, m, nil, Upgrader{}, limit, 5*time.Second, len(cases))
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%d/%v", tc.size, tc.byteWrite), func(t *testing.T) {
				c := a.client(t)
				pad := tc.size - len(directTestRequest(a.addr, "X-Pad: \r\n"))
				req := directTestRequest(a.addr, "X-Pad: "+strings.Repeat("x", pad)+"\r\n")
				if len(req) != tc.size {
					t.Fatalf("request size %d", len(req))
				}
				packet := []byte(req)
				if tc.status == 101 {
					packet = append(packet, frameBytes(true, frame.OpBinary, true, []byte("tail"))...)
				}
				if tc.byteWrite {
					for i := range packet {
						if _, err := c.Write(packet[i : i+1]); err != nil {
							t.Fatal(err)
						}
					}
				} else if _, err := c.Write(packet); err != nil {
					t.Fatal(err)
				}
				br := bufio.NewReader(c)
				resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
				if err != nil {
					t.Fatal(err)
				}
				if resp.StatusCode != tc.status {
					t.Fatalf("status %d, want %d", resp.StatusCode, tc.status)
				}
				if tc.status == 101 {
					if got := string(directTestReadFrame(t, br)); got != "tail" {
						t.Fatalf("pipelined echo %q", got)
					}
				}
			})
		}
	})
}

func TestEngineServeLargePipelined(t *testing.T) {
	forAdmitModes(t, func(t *testing.T, m admitMode) {
		a := newAdmitTest(t, m, nil, Upgrader{}, engineHeaderLimit, 5*time.Second, 2)
		for _, split := range []bool{false, true} {
			c := a.client(t)
			req := []byte(directTestRequest(a.addr, "X-Pad: "+strings.Repeat("p", 3000)+"\r\n"))
			var frames [][]byte
			packet := []byte(nil)
			for i := 0; i < 3; i++ {
				p := bytes.Repeat([]byte{byte('a' + i)}, 40<<10)
				frames = append(frames, p)
				packet = append(packet, frameBytes(true, frame.OpBinary, true, p)...)
			}
			if split {
				// Split header first, then header end plus frames in one write
				if _, err := c.Write(req[:100]); err != nil {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond)
				req = req[100:]
			}
			if _, err := c.Write(append(req, packet...)); err != nil {
				t.Fatal(err)
			}
			br := bufio.NewReader(c)
			resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
			if err != nil || resp.StatusCode != 101 {
				t.Fatalf("handshake %v %v", resp, err)
			}
			for i, want := range frames {
				first, err := br.Peek(2)
				if err != nil {
					t.Fatal(err)
				}
				hdr := make([]byte, frame.HeaderSize(first[0], first[1]))
				if _, err := io.ReadFull(br, hdr); err != nil {
					t.Fatal(err)
				}
				h, _, err := frame.DecodeHeader(hdr)
				if err != nil {
					t.Fatal(err)
				}
				got := make([]byte, h.Length)
				if _, err := io.ReadFull(br, got); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("split %v frame %d differs", split, i)
				}
			}
		}
	})
}

func admitListenerOf(e *Engine) *engineListener {
	e.listenerMu.Lock()
	defer e.listenerMu.Unlock()
	for l := range e.listeners {
		return l
	}
	return nil
}

func TestEngineServeDirectNoPromotionAfterStop(t *testing.T) {
	a := newAdmitTest(t, admitDirect, nil, Upgrader{}, engineHeaderLimit, 5*time.Second, 1)
	c := a.client(t)
	l := admitListenerOf(a.e)
	// The warm-up connection's handshake closes on its EOF
	for deadline := time.Now().Add(2 * time.Second); l.loopPending.Load() != 1; {
		if time.Now().After(deadline) {
			t.Fatalf("pending handshakes %d, want 1", l.loopPending.Load())
		}
		time.Sleep(time.Millisecond)
	}
	l.stopped.Store(true)
	if _, err := io.WriteString(c, directTestRequest(a.addr, "")); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(c)
	if err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatal(err)
	}
	if len(b) != 0 {
		t.Fatalf("stopped listener answered %q", b)
	}
	if a.e.Count() != 0 || l.loopPending.Load() != 0 {
		t.Fatalf("count %d pending %d", a.e.Count(), l.loopPending.Load())
	}
}

type admitPanicOpen struct{ echoEngineHandler }

func (admitPanicOpen) HandleOpen(*Conn) { panic("open") }

func TestEngineServeDirectOpenPanic(t *testing.T) {
	a := newAdmitTest(t, admitDirect, admitPanicOpen{}, Upgrader{}, engineHeaderLimit, 5*time.Second, 1)
	c := a.client(t)
	_ = upgradeTestClient(t, c, a.addr)
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection survived HandleOpen panic")
	}
	_ = a.e.Close()
	select {
	case <-a.done:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return")
	}
}

func countFDs(t *testing.T) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	return len(ents)
}

func TestEngineServeDirectFDs(t *testing.T) {
	// Start the runtime poller before the baseline
	if warm, err := net.Listen("tcp4", "127.0.0.1:0"); err == nil {
		_ = warm.Close()
	}
	before := countFDs(t)
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 3, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 10; round++ {
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		clients := []net.Conn{directTestDial(t, addr)}
		for i := 0; i < 40; i++ {
			clients = append(clients, directTestDial(t, addr))
		}
		done := make(chan error, 1)
		go func() { done <- e.serveListener(ln, 1024, 200*time.Millisecond) }()
		waitAdmitCounts(t, e, uint64(round+1), uint64(40*(round+1)))
		var wg sync.WaitGroup
		for i, c := range clients[1:] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close()
				switch i % 5 {
				case 0: // upgrade, echo, close
					br := bufio.NewReader(c)
					if _, err := io.WriteString(c, directTestRequest(addr, "")); err != nil {
						return
					}
					if resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet}); err != nil || resp.StatusCode != 101 {
						return
					}
					_, _ = c.Write(frameBytes(true, frame.OpBinary, true, []byte("x")))
					_, _ = br.ReadByte()
				case 1: // rejection
					_, _ = io.WriteString(c, "POST / HTTP/1.1\r\nHost: x\r\n\r\n")
					_, _ = io.ReadAll(c)
				case 2: // EOF mid-header
					_, _ = io.WriteString(c, "GET / HTTP/1.1\r\n")
				case 3: // timeout
					_, _ = io.ReadAll(c)
				case 4: // left pending until Serve stops
					time.Sleep(50 * time.Millisecond)
				}
			}()
		}
		wg.Wait()
		_ = clients[0].Close()
		_ = ln.Close()
		<-done
	}
	_ = e.Close()
	deadline := time.Now().Add(3 * time.Second)
	for countFDs(t) != before {
		if time.Now().After(deadline) {
			t.Fatalf("fds %d, want %d", countFDs(t), before)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestEngineServeStopUnderLoad(t *testing.T) {
	for _, stop := range []string{"deadline", "close", "engine"} {
		t.Run(stop, func(t *testing.T) {
			e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 2, SpinBudget: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			addr := ln.Addr().String()
			done := make(chan error, 1)
			go func() { done <- e.serveListener(ln, 4096, time.Second) }()
			var l *engineListener
			for l == nil {
				l = admitListenerOf(e)
				time.Sleep(time.Millisecond)
			}
			quit := make(chan struct{})
			var wg sync.WaitGroup
			var mu sync.Mutex
			var held []net.Conn
			for i := 0; i < 16; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-quit:
							return
						default:
						}
						c, err := net.DialTimeout("tcp", addr, time.Second)
						if err != nil {
							continue
						}
						_ = c.SetDeadline(time.Now().Add(2 * time.Second))
						br := bufio.NewReader(c)
						if _, err := io.WriteString(c, directTestRequest(addr, "")); err != nil {
							_ = c.Close()
							continue
						}
						resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
						if err != nil || resp.StatusCode != 101 {
							_ = c.Close()
							continue
						}
						mu.Lock()
						held = append(held, c)
						mu.Unlock()
					}
				}()
			}
			time.Sleep(300 * time.Millisecond)
			switch stop {
			case "deadline":
				_ = ln.SetDeadline(time.Now())
			case "close":
				_ = ln.Close()
			case "engine":
				go func() { _ = e.Close() }()
			}
			var serveErr error
			select {
			case serveErr = <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("Serve did not return under load")
			}
			switch stop {
			case "deadline":
				if !errors.Is(serveErr, os.ErrDeadlineExceeded) {
					t.Fatalf("Serve returned %v", serveErr)
				}
			default:
				if !errors.Is(serveErr, net.ErrClosed) {
					t.Fatalf("Serve returned %v", serveErr)
				}
			}
			l.mu.Lock()
			goroutinePending := len(l.pending)
			l.mu.Unlock()
			if n := l.loopPending.Load(); n != 0 || goroutinePending != 0 {
				t.Fatalf("pending handshakes after Serve: loop %d goroutine %d", n, goroutinePending)
			}
			after := e.Count()
			time.Sleep(100 * time.Millisecond)
			if c := e.Count(); c > after {
				t.Fatalf("promoted after Serve returned: %d > %d", c, after)
			}
			close(quit)
			wg.Wait()
			mu.Lock()
			for _, c := range held {
				_ = c.Close()
			}
			mu.Unlock()
			la, da, empty := admitCounts(e)
			t.Logf("listener accepts %d, direct accepts %d, empty drains %d, upgraded %d", la, da, empty, len(held))
			if la+da == 0 {
				t.Fatal("no loop-side admission")
			}
		})
	}
}

func TestEngineServeStalledHandshakes(t *testing.T) {
	const stalled = 1000
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 1, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	done := make(chan error, 1)
	go func() { done <- e.Serve(ln) }()
	echoConn := directTestDial(t, addr)
	if err := echoConn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	br := upgradeTestClient(t, echoConn, addr)
	conns := make([]net.Conn, 0, stalled)
	for i := 0; i < stalled; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
		_, _ = io.WriteString(c, "GET / HTTP/1.1\r\nHost: ")
	}
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for directTestPending(e) < stalled {
		if time.Now().After(deadline) {
			t.Fatalf("pending %d, want %d", directTestPending(e), stalled)
		}
		time.Sleep(5 * time.Millisecond)
	}
	var worst time.Duration
	for i := 0; i < 200; i++ {
		if i%10 == 0 {
			// Trickle bytes to some stalled handshakes meanwhile
			for _, c := range conns[i : i+50] {
				_, _ = c.Write([]byte("x"))
			}
		}
		start := time.Now()
		msg := []byte(fmt.Sprint(i))
		if _, err := echoConn.Write(frameBytes(true, frame.OpBinary, true, msg)); err != nil {
			t.Fatal(err)
		}
		if got := directTestReadFrame(t, br); !bytes.Equal(got, msg) {
			t.Fatalf("echo %q", got)
		}
		worst = max(worst, time.Since(start))
	}
	t.Logf("worst echo RTT with %d stalled handshakes: %v", stalled, worst)
	if worst > time.Second {
		t.Fatalf("echo RTT %v", worst)
	}
	_ = e.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return")
	}
	for _, c := range conns[:10] {
		_ = c.SetDeadline(time.Now().Add(time.Second))
		if _, err := io.ReadAll(c); err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatal("stalled handshake not closed")
			}
		}
	}
}

func TestEngineServeAndHandler(t *testing.T) {
	e, err := NewEngine(echoEngineHandler{}, EngineOptions{Workers: 2, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	hs := httptest.NewServer(e.Handler())
	defer hs.Close()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = e.Serve(ln) }()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		addr := ln.Addr().String()
		if i%2 == 0 {
			addr = strings.TrimPrefix(hs.URL, "http://")
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := net.Dial("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(3 * time.Second))
			br := bufio.NewReader(c)
			if _, err := io.WriteString(c, directTestRequest(addr, "")); err != nil {
				t.Error(err)
				return
			}
			if resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet}); err != nil || resp.StatusCode != 101 {
				t.Errorf("handshake %v %v", resp, err)
				return
			}
			for j := 0; j < 20; j++ {
				msg := []byte(fmt.Sprint(i, j))
				if _, err := c.Write(frameBytes(true, frame.OpBinary, true, msg)); err != nil {
					t.Error(err)
					return
				}
				first, err := br.Peek(2)
				if err != nil {
					t.Error(err)
					return
				}
				hdr := make([]byte, frame.HeaderSize(first[0], first[1]))
				_, _ = io.ReadFull(br, hdr)
				h, _, _ := frame.DecodeHeader(hdr)
				got := make([]byte, h.Length)
				_, _ = io.ReadFull(br, got)
				if !bytes.Equal(got, msg) {
					t.Errorf("echo %q", got)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestEngineHandshakePollTimeout(t *testing.T) {
	s := &shard{}
	if got := s.pollTimeout(0); got != enginePollTimeoutMs {
		t.Fatalf("idle timeout %d", got)
	}
	if got := s.pollTimeout(3); got != 0 {
		t.Fatalf("spin timeout %d", got)
	}
	h := &engineHandshake{}
	s.hsHead = h
	for _, tc := range []struct {
		in       time.Duration
		min, max int
	}{
		{-time.Second, 1, 1},
		{0, 1, 1},
		{time.Microsecond, 1, 1},
		{1500 * time.Microsecond, 1, 2},
		{50 * time.Millisecond, 49, 50},
		{time.Hour, enginePollTimeoutMs, enginePollTimeoutMs},
	} {
		h.deadline = nanotime() + int64(tc.in)
		if got := s.pollTimeout(0); got < tc.min || got > tc.max {
			t.Fatalf("deadline in %v: timeout %d, want %d..%d", tc.in, got, tc.min, tc.max)
		}
	}
}

func TestLenderPollHandshakeDeadline(t *testing.T) {
	full := time.Now().Add(-enginePollTimeoutMs * time.Millisecond)
	for _, c := range []struct {
		name    string
		timeout int
		parked  time.Time
		n       int
		ran     bool
		want    int
	}{
		{"full tick", enginePollTimeoutMs, full, 0, false, lenderIdle},
		{"deadline wake", 7, time.Time{}, 0, false, lenderNeither},
		{"one ms deadline", 1, time.Time{}, 0, false, lenderNeither},
		{"deadline with events", 7, time.Time{}, 1, false, lenderActive},
		{"deadline with tasks", 7, time.Time{}, 0, true, lenderActive},
		{"spin poll", 0, time.Time{}, 0, false, lenderActive},
		{"early full tick", enginePollTimeoutMs, time.Now(), 0, false, lenderActive},
	} {
		if got := lenderPoll(c.timeout, c.parked, c.n, c.ran); got != c.want {
			t.Errorf("%s: lenderPoll = %d, want %d", c.name, got, c.want)
		}
	}
}

// listenerOptions reads the option values a socket accepted on ln inherits
func listenerOptions(t *testing.T, ln *net.TCPListener) [len(acceptedOptionKeys)]int {
	t.Helper()
	raw, err := ln.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var v [len(acceptedOptionKeys)]int
	ok := false
	if err := raw.Control(func(fd uintptr) { v, ok = socketOptions(int(fd)) }); err != nil || !ok {
		t.Fatal("read listener options")
	}
	return v
}

func TestNativeAcceptorProbeOptions(t *testing.T) {
	plain, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defaults := listenerOptions(t, plain)
	_ = plain.Close()
	timing := map[int]bool{syscall.TCP_KEEPIDLE: true, syscall.TCP_KEEPINTVL: true, syscall.TCP_KEEPCNT: true}
	for _, tc := range []struct {
		name       string
		lc         net.ListenConfig
		wantTiming bool
	}{
		{"keepalive-off", net.ListenConfig{KeepAlive: -1}, false},
		{"default", net.ListenConfig{}, true},
		// Keepalive timing equal to the OS defaults is still set, so it stays
		// fixed under later sysctl changes
		{"os-default-timing", net.ListenConfig{KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     time.Duration(defaults[2]) * time.Second,
			Interval: time.Duration(defaults[3]) * time.Second,
			Count:    defaults[4],
		}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := tc.lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			c, err := net.Dial("tcp", l.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			sc, err := l.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer sc.Close()
			a := newNativeAcceptor(&engineListener{listener: l})
			if a == nil || !a.probe(sc.(*net.TCPConn)) {
				t.Fatal("probe failed")
			}
			want, ok := readAcceptedOptions(sc.(*net.TCPConn))
			if !ok {
				t.Fatal("read accepted options")
			}
			inherited := listenerOptions(t, l.(*net.TCPListener))
			got := map[int]int{}
			for _, o := range a.options {
				got[o.name] = o.value
			}
			for i, w := range want {
				v, set := got[w.name]
				if set && v != w.value {
					t.Fatalf("option %d = %d, ln.Accept gives %d", w.name, v, w.value)
				}
				switch {
				case timing[w.name] && tc.wantTiming:
					if !set {
						t.Fatalf("keepalive option %d not set explicitly (options %v)", w.name, a.options)
					}
				case w.value != inherited[i]:
					if !set {
						t.Fatalf("option %d differs from the listener but is not set (options %v)", w.name, a.options)
					}
				case set:
					t.Fatalf("option %d is inherited but set (options %v)", w.name, a.options)
				}
			}
		})
	}
}

func TestNativeAddressPreservesIPv6Zone(t *testing.T) {
	loopback, err := net.InterfaceByName("lo")
	if err != nil {
		t.Skip(err)
	}
	a := new(nativeAcceptor)
	sa := &syscall.SockaddrInet6{Port: 9001, ZoneId: uint32(loopback.Index)}
	copy(sa.Addr[:], net.ParseIP("fe80::1"))
	for range 2 {
		if got := a.tcpAddr(sa).String(); got != "[fe80::1%lo]:9001" {
			t.Fatalf("address: %s", got)
		}
	}
	sa.ZoneId = 1 << 30
	if got := a.tcpAddr(sa).String(); got != "[fe80::1%1073741824]:9001" {
		t.Fatalf("unknown zone: %s", got)
	}
}

func TestNativeAcceptorFallsBackOnUnusableSocket(t *testing.T) {
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a := newNativeAcceptor(&engineListener{listener: ln})
	// A Unix socket cannot inherit TCP options
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fds[0])
	defer syscall.Close(fds[1])
	a.verifyOptions(fds[0])
	if a.raw != nil {
		t.Fatal("native accept stayed enabled after failed option verification")
	}
	a.drain()
}

func TestNativeAcceptorStopsOnClosedListener(t *testing.T) {
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client := directTestDial(t, ln.Addr().String())
	defer client.Close()
	conn, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	a := newNativeAcceptor(&engineListener{listener: ln})
	ln.Close()
	if a.probe(conn) {
		t.Fatal("probe succeeded after listener close")
	}
	if _, ok := a.probedValues(); ok {
		t.Fatal("read options from closed listener")
	}
	a.verifyOptions(-1)
	a.drain()
	conn.Close()
	if a.probe(conn) {
		t.Fatal("probe succeeded on closed connection")
	}
	a.acceptedConn(conn, 0)
	if a.raw != nil || a.l.loopPending.Load() != 0 {
		t.Fatal("queued a closed connection")
	}
}
