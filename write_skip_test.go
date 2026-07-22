package maws

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// wireTapConn tees everything written through it into a buffer so a test can
// inspect the frames a Conn put on the wire
type wireTapConn struct {
	net.Conn
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *wireTapConn) Write(p []byte) (int, error) {
	r.mu.Lock()
	r.buf.Write(p)
	r.mu.Unlock()
	return r.Conn.Write(p)
}

func (r *wireTapConn) reset() {
	r.mu.Lock()
	r.buf.Reset()
	r.mu.Unlock()
}

func (r *wireTapConn) recorded() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.buf.Bytes()...)
}

// newDeflatePair builds a compression-enabled server/client Conn pair over a
// net.Pipe, each transport wrapped in a wire tap
func newDeflatePair(t *testing.T) (srv, cli *Conn, srvRec, cliRec *wireTapConn) {
	t.Helper()
	sp, cp := net.Pipe()
	t.Cleanup(func() {
		_ = sp.Close()
		_ = cp.Close()
	})
	srvRec = &wireTapConn{Conn: sp}
	cliRec = &wireTapConn{Conn: cp}
	srv = newConn(srvRec, bufio.NewReaderSize(srvRec, 4096), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	cli = newConn(cliRec, bufio.NewReaderSize(cliRec, 4096), false, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	return srv, cli, srvRec, cliRec
}

// checkFirstFrame decodes the first frame on the recorded wire and asserts its
// RSV1 bit and payload length against the raw message size
func checkFirstFrame(t *testing.T, wire []byte, rawLen int, wantCompressed bool) {
	t.Helper()
	h, _, err := frame.DecodeHeader(wire)
	if err != nil {
		t.Fatalf("decode recorded header: %v", err)
	}
	if h.RSV1 != wantCompressed {
		t.Fatalf("RSV1 = %v, want %v", h.RSV1, wantCompressed)
	}
	if wantCompressed {
		if h.Length >= int64(rawLen) {
			t.Fatalf("compressed frame length %d, want < raw %d", h.Length, rawLen)
		}
	} else if h.Length < int64(rawLen) {
		t.Fatalf("uncompressed frame length %d, want >= raw %d", h.Length, rawLen)
	}
}

// roundTrip sends payload from w to r using send, waits for both sides, and
// asserts the message arrived intact
func roundTrip(t *testing.T, r *Conn, send func() error, payload []byte) {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- send() }()
	typ, got, err := r.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if werr := <-errCh; werr != nil {
		t.Fatalf("write: %v", werr)
	}
	if typ != Binary || !bytes.Equal(got, payload) {
		t.Fatalf("round trip mismatch: typ=%d len=%d, want Binary len=%d", typ, len(got), len(payload))
	}
}

func incompressiblePayload(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return b
}

// TestWriteSkipIncompressibleMessage drives WriteMessage on a deflate pair: an
// incompressible payload must travel uncompressed (RSV1 clear, full size), and
// a compressible one on the same conn must still travel compressed
func TestWriteSkipIncompressibleMessage(t *testing.T) {
	srv, cli, srvRec, _ := newDeflatePair(t)

	raw := incompressiblePayload(t, 8<<10)
	srvRec.reset()
	roundTrip(t, cli, func() error { return srv.WriteMessage(Binary, raw) }, raw)
	checkFirstFrame(t, srvRec.recorded(), len(raw), false)

	comp := bytes.Repeat([]byte("maws deflate skip "), 512)
	srvRec.reset()
	roundTrip(t, cli, func() error { return srv.WriteMessage(Binary, comp) }, comp)
	checkFirstFrame(t, srvRec.recorded(), len(comp), true)
}

// TestWriteSkipStreamingWriter covers the same decision through NextWriter,
// whose compressed body is emitted by flushCompressedMessageLocked
func TestWriteSkipStreamingWriter(t *testing.T) {
	srv, cli, srvRec, _ := newDeflatePair(t)

	stream := func(payload []byte) func() error {
		return func() error {
			w, err := srv.NextWriter(Binary)
			if err != nil {
				return err
			}
			if _, err := w.Write(payload); err != nil {
				return err
			}
			return w.Close()
		}
	}

	raw := incompressiblePayload(t, 8<<10)
	srvRec.reset()
	roundTrip(t, cli, stream(raw), raw)
	checkFirstFrame(t, srvRec.recorded(), len(raw), false)

	comp := bytes.Repeat([]byte("maws deflate skip "), 512)
	srvRec.reset()
	roundTrip(t, cli, stream(comp), comp)
	checkFirstFrame(t, srvRec.recorded(), len(comp), true)
}

// TestWriteSkipClientMasked sends an incompressible payload from the client
// side: the recorded frame must be masked with RSV1 clear and arrive intact
func TestWriteSkipClientMasked(t *testing.T) {
	srv, cli, _, cliRec := newDeflatePair(t)

	raw := incompressiblePayload(t, 8<<10)
	cliRec.reset()
	roundTrip(t, srv, func() error { return cli.WriteMessage(Binary, raw) }, raw)

	h, _, err := frame.DecodeHeader(cliRec.recorded())
	if err != nil {
		t.Fatalf("decode recorded header: %v", err)
	}
	if !h.Masked {
		t.Fatal("client data frame was not masked")
	}
	if h.RSV1 {
		t.Fatal("incompressible client message went out with RSV1 set")
	}
	if h.Length < int64(len(raw)) {
		t.Fatalf("uncompressed frame length %d, want >= raw %d", h.Length, len(raw))
	}
}

// TestWriteSkipFramingEdges pins the skip at framing boundaries: 1-byte and
// 125-byte (the 7-bit length maximum) incompressible payloads go out raw with
// the exact advertised length and RSV1 clear
func TestWriteSkipFramingEdges(t *testing.T) {
	for _, n := range []int{1, 125} {
		srv, cli, srvRec, _ := newDeflatePair(t)
		raw := incompressiblePayload(t, n)
		srvRec.reset()
		roundTrip(t, cli, func() error { return srv.WriteMessage(Binary, raw) }, raw)
		h, _, err := frame.DecodeHeader(srvRec.recorded())
		if err != nil {
			t.Fatalf("size %d: decode recorded header: %v", n, err)
		}
		if h.RSV1 {
			t.Fatalf("size %d: RSV1 set on a skipped message", n)
		}
		if h.Length != int64(n) {
			t.Fatalf("size %d: frame length %d, want exactly %d", n, h.Length, n)
		}
	}
}

// TestWriteSkipPingInterleaved interleaves a ping between two skipped messages
// and follows with a compressible one: control traffic must not disturb the
// per-message skip decision, and the pong must not corrupt the server's read
// stream. Runs over TCP (not net.Pipe) so the inline pong write cannot deadlock
// against a blocked data write
func TestWriteSkipPingInterleaved(t *testing.T) {
	s, c := tcpPair(t)
	srvRec := &wireTapConn{Conn: s}
	srv := newConn(srvRec, bufio.NewReader(srvRec), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	cli := newConn(c, bufio.NewReader(c), false, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
	t.Cleanup(func() { _ = s.Close(); _ = c.Close() })

	raw1 := incompressiblePayload(t, 512)
	raw2 := incompressiblePayload(t, 512)
	comp := bytes.Repeat([]byte("maws deflate skip "), 512)
	if err := srv.WriteMessage(Binary, raw1); err != nil {
		t.Fatalf("write raw1: %v", err)
	}
	if err := srv.Ping([]byte("k")); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if err := srv.WriteMessage(Binary, raw2); err != nil {
		t.Fatalf("write raw2: %v", err)
	}
	if err := srv.WriteMessage(Binary, comp); err != nil {
		t.Fatalf("write comp: %v", err)
	}

	// The client answers the ping inline while reading; all three messages
	// must arrive intact
	for i, want := range [][]byte{raw1, raw2, comp} {
		typ, got, err := cli.ReadMessage()
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if typ != Binary || !bytes.Equal(got, want) {
			t.Fatalf("read %d: typ=%d len=%d, want Binary len=%d", i, typ, len(got), len(want))
		}
	}

	// Recorded wire order: skipped, ping, skipped, compressed
	wr := bufio.NewReader(bytes.NewReader(srvRec.recorded()))
	frames := []struct {
		op      frame.Opcode
		rsv1    bool
		wantLen int64 // -1 skips the length check
	}{
		{frame.OpBinary, false, int64(len(raw1))},
		{frame.OpPing, false, 1},
		{frame.OpBinary, false, int64(len(raw2))},
		{frame.OpBinary, true, -1},
	}
	for i, want := range frames {
		h, _ := readFrame(t, wr)
		if h.Opcode != want.op || h.RSV1 != want.rsv1 {
			t.Fatalf("frame %d: op=%d rsv1=%v, want op=%d rsv1=%v", i, h.Opcode, h.RSV1, want.op, want.rsv1)
		}
		if want.wantLen >= 0 && h.Length != want.wantLen {
			t.Fatalf("frame %d: length %d, want %d", i, h.Length, want.wantLen)
		}
	}

	// The pong the client sent must sit cleanly in the server's read stream:
	// a data message written after it is read straight through
	if err := cli.WriteMessage(Binary, []byte("done")); err != nil {
		t.Fatalf("client write: %v", err)
	}
	typ, got, err := srv.ReadMessage()
	if err != nil || typ != Binary || string(got) != "done" {
		t.Fatalf("server read after pong = (%d, %q, %v), want (Binary, done, nil)", typ, got, err)
	}
}

// TestWriteSkipDialRoundTrip runs an incompressible payload through a real
// Dialer handshake against a compression-enabled echo server
func TestWriteSkipDialRoundTrip(t *testing.T) {
	srv := echoUpgradeServer(t, true)
	d := &Dialer{Compression: true, HandshakeTimeout: 5 * time.Second}
	c, _, err := d.Dial(context.Background(), httpToWS(srv.URL))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.CloseNow()

	raw := incompressiblePayload(t, 8<<10)
	if err := c.WriteMessage(Binary, raw); err != nil {
		t.Fatalf("write: %v", err)
	}
	typ, got, err := c.ReadMessage()
	if err != nil || typ != Binary || !bytes.Equal(got, raw) {
		t.Fatalf("echo = (%d, len %d, %v), want (Binary, len %d, nil)", typ, len(got), err, len(raw))
	}
	if err := c.Close(StatusNormalClosure, ""); err != nil {
		t.Fatalf("close: %v", err)
	}
}
