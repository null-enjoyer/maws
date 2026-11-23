//go:build linux

package maws

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pmd"
)

// preparedHub records opened connections and teardown causes
type preparedHub struct {
	open   chan *Conn
	mu     sync.Mutex
	closed map[*Conn]error
}

func newPreparedHub(n int) *preparedHub {
	return &preparedHub{open: make(chan *Conn, n), closed: map[*Conn]error{}}
}

func (h *preparedHub) Handle(*Conn, MessageType, []byte) error { return nil }
func (h *preparedHub) HandleOpen(c *Conn)                      { h.open <- c }
func (h *preparedHub) HandleClose(c *Conn, err error) {
	h.mu.Lock()
	h.closed[c] = err
	h.mu.Unlock()
}

func (h *preparedHub) cause(c *Conn) (closed bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	err, closed = h.closed[c]
	return closed, err
}

func (h *preparedHub) next(t *testing.T) *Conn {
	t.Helper()
	select {
	case c := <-h.open:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("HandleOpen not called within 5s")
		return nil
	}
}

func newPreparedEngine(t *testing.T, h *preparedHub, wq int) string {
	t.Helper()
	eng, err := NewEngine(h, EngineOptions{
		Upgrader:        Upgrader{Compression: true},
		Workers:         2,
		SpinBudget:      -1,
		WriteQueueLimit: wq,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(eng.Handler())
	t.Cleanup(func() {
		srv.Close()
		_ = eng.Close()
	})
	return srv.URL
}

// preparedRawDial completes a handshake, optionally offering permessage-deflate,
// and returns the socket with its reader. rcvbuf > 0 shrinks the receive buffer
func preparedRawDial(t *testing.T, rawURL string, deflate bool, rcvbuf int) (net.Conn, *bufio.Reader) {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if rcvbuf > 0 {
		if err := conn.(*net.TCPConn).SetReadBuffer(rcvbuf); err != nil {
			t.Fatal(err)
		}
	}
	key, err := httphead.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	req := "GET / HTTP/1.1\r\nHost: " + u.Host + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\nSec-WebSocket-Version: 13\r\n"
	if deflate {
		req += "Sec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover\r\n"
	}
	if _, err := conn.Write([]byte(req + "\r\n")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := strings.Contains(resp.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate"); got != deflate {
		t.Fatalf("deflate negotiated = %v, want %v", got, deflate)
	}
	return conn, br
}

// readMessageFrame reads one frame and inflates it when RSV1 is set
func readMessageFrame(t *testing.T, br *bufio.Reader) (rsv1 bool, typ byte, payload []byte) {
	t.Helper()
	h, p := readFrame(t, br)
	if !h.FIN {
		t.Fatal("fragmented server frame")
	}
	if h.RSV1 {
		out, err := pmd.Decompress(nil, p, 0)
		if err != nil {
			t.Fatalf("inflate: %v", err)
		}
		p = out
	}
	return h.RSV1, byte(h.Opcode), p
}

func TestEnginePreparedMixedPeers(t *testing.T) {
	h := newPreparedHub(4)
	u := newPreparedEngine(t, h, 0)
	type peer struct {
		deflate bool
		conn    net.Conn
		br      *bufio.Reader
		sc      *Conn
	}
	peers := make([]*peer, 4)
	for i := range peers {
		p := &peer{deflate: i%2 == 0}
		p.conn, p.br = preparedRawDial(t, u, p.deflate, 0)
		p.sc = h.next(t)
		peers[i] = p
	}
	msgs := []struct {
		typ          MessageType
		data         []byte
		compressible bool
	}{
		{Text, preparedText(16 << 10), true},
		{Binary, preparedRandom(16 << 10), false},
		{Binary, preparedText(200 << 10), true},
		{Text, nil, false},
	}
	for _, msg := range msgs {
		m := mustPrepare(t, msg.typ, msg.data)
		for _, p := range peers {
			if err := p.sc.WritePreparedMessage(m); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i, p := range peers {
		_ = p.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		for j, msg := range msgs {
			rsv1, op, got := readMessageFrame(t, p.br)
			wantRSV1 := p.deflate && msg.compressible
			if rsv1 != wantRSV1 || op != byte(msg.typ) || !bytes.Equal(got, msg.data) {
				t.Fatalf("peer %d (deflate %v) message %d: rsv1 %v op %d len %d", i, p.deflate, j, rsv1, op, len(got))
			}
		}
	}
}

// TestEnginePreparedPartialWriteOwned leaves most of a frame in the Engine
// queue, then destroys the prepared frame. The peer must still read the
// original bytes in order, so the queue owns a copy
func TestEnginePreparedPartialWriteOwned(t *testing.T) {
	h := newPreparedHub(1)
	u := newPreparedEngine(t, h, 64<<20)
	conn, br := preparedRawDial(t, u, false, 0)
	sc := h.next(t)
	ec := engineConnOf(t, sc)

	// Larger than loopback socket buffers, with the peer not yet reading
	big := preparedRandom(32 << 20)
	m := mustPrepare(t, Binary, big)
	second := mustPrepare(t, Text, []byte("after"))
	if err := sc.WritePreparedMessage(m); err != nil {
		t.Fatal(err)
	}
	// Destroy the frame while its tail is queued, before a later append could
	// move the queue to new storage
	ec.wmu.Lock()
	queued := len(ec.wq) - ec.woff
	for i := range m.frame {
		m.frame[i] = 0xEE
	}
	ec.wmu.Unlock()
	if queued == 0 {
		t.Fatal("expected a partial write with queued bytes")
	}
	if err := sc.WritePreparedMessage(second); err != nil {
		t.Fatal(err)
	}
	ec.wmu.Lock()
	for i := range second.frame {
		second.frame[i] = 0xEE
	}
	ec.wmu.Unlock()
	if err := sc.WriteMessage(Binary, []byte("plain")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	_, op, got := readMessageFrame(t, br)
	if op != byte(Binary) || !bytes.Equal(got, big) {
		t.Fatal("queued prepared frame changed after the caller returned")
	}
	if _, _, got = readMessageFrame(t, br); string(got) != "after" {
		t.Fatalf("second message %q", got)
	}
	if _, _, got = readMessageFrame(t, br); string(got) != "plain" {
		t.Fatalf("third message %q", got)
	}
}

func TestEnginePreparedSlowConsumer(t *testing.T) {
	const limit = 256 << 10
	h := newPreparedHub(3)
	u := newPreparedEngine(t, h, limit)
	overConn, overBr := preparedRawDial(t, u, false, 0)
	over := h.next(t)
	slowConn, _ := preparedRawDial(t, u, false, 4096)
	slow := h.next(t)
	fastConn, fastBr := preparedRawDial(t, u, true, 0)
	fast := h.next(t)

	// A frame over the limit is rejected whole before touching the wire
	if err := over.WritePreparedMessage(mustPrepare(t, Binary, preparedRandom(limit))); !errors.Is(err, errEngineSlowConsumer) {
		t.Fatalf("over-limit frame: %v", err)
	}
	_ = overConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	rest, _ := io.ReadAll(overBr)
	if len(rest) >= limit || (len(rest) > 0 && rest[0]&0x0f == byte(Binary)) {
		t.Fatalf("over-limit frame reached the wire: %d bytes", len(rest))
	}

	m := mustPrepare(t, Binary, preparedText(64<<10))
	var err error
	writes := 0
	for ; writes < 1000 && err == nil; writes++ {
		err = slow.WritePreparedMessage(m)
	}
	if !errors.Is(err, errEngineSlowConsumer) {
		t.Fatalf("slow consumer after %d writes: %v", writes, err)
	}
	if err := fast.WritePreparedMessage(m); err != nil {
		t.Fatalf("healthy peer: %v", err)
	}
	_ = fastConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if rsv1, _, got := readMessageFrame(t, fastBr); !rsv1 || !bytes.Equal(got, preparedText(64<<10)) {
		t.Fatal("healthy peer got a wrong frame")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		ok, cause := h.cause(slow)
		if ok {
			if !errors.Is(cause, errEngineSlowConsumer) {
				t.Fatalf("slow teardown cause %v", cause)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("slow consumer not torn down")
		}
		time.Sleep(time.Millisecond)
	}
	_ = slowConn
	if ok, _ := h.cause(fast); ok {
		t.Fatal("healthy peer torn down")
	}
}

// TestEnginePreparedCloseRace broadcasts from several goroutines while peers
// close, the server closes some connections and the Engine shuts down. Every
// delivered prefix must keep per-publisher order
func TestEnginePreparedCloseRace(t *testing.T) {
	const peers, publishers, perPublisher = 8, 4, 300
	h := newPreparedHub(peers)
	eng, err := NewEngine(h, EngineOptions{Upgrader: Upgrader{Compression: true}, Workers: 2, SpinBudget: -1})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(eng.Handler())
	defer srv.Close()

	clients := make([]*Conn, peers)
	servers := make([]*Conn, peers)
	for i := range clients {
		d := &Dialer{Compression: i%2 == 0}
		clients[i], _, err = d.Dial(t.Context(), httpToWS(srv.URL))
		if err != nil {
			t.Fatal(err)
		}
		servers[i] = h.next(t)
	}
	var readers sync.WaitGroup
	for i, c := range clients {
		readers.Go(func() {
			defer c.CloseNow()
			last := make([]int, publishers)
			for k := range last {
				last[k] = -1
			}
			for n := 0; ; n++ {
				if i%4 == 1 && n == 50 {
					_ = c.CloseNow()
					return
				}
				if i%4 == 3 && n == 80 {
					_ = c.Close(StatusNormalClosure, "")
				}
				_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
				_, data, err := c.ReadMessage()
				if err != nil {
					return
				}
				pub, seq := int(binary.BigEndian.Uint32(data)), int(binary.BigEndian.Uint32(data[4:]))
				if seq <= last[pub] {
					t.Errorf("peer %d publisher %d: seq %d after %d", i, pub, seq, last[pub])
					return
				}
				last[pub] = seq
			}
		})
	}
	var pubs sync.WaitGroup
	for p := range publishers {
		pubs.Go(func() {
			for seq := range perPublisher {
				body := preparedText(2048)
				binary.BigEndian.PutUint32(body, uint32(p))
				binary.BigEndian.PutUint32(body[4:], uint32(seq))
				m, err := NewPreparedMessage(Binary, body)
				if err != nil {
					t.Error(err)
					return
				}
				for _, sc := range servers {
					_ = sc.WritePreparedMessage(m)
				}
				if p == 0 && seq == perPublisher/2 {
					_ = servers[2].CloseNow()
				}
				if p == 1 && seq == perPublisher*2/3 {
					go eng.Close()
				}
			}
		})
	}
	pubs.Wait()
	_ = eng.Close()
	readers.Wait()
	m := mustPrepare(t, Text, []byte("late"))
	for _, sc := range servers {
		if err := sc.WritePreparedMessage(m); err == nil {
			t.Fatal("write after Engine.Close succeeded")
		}
	}
}
