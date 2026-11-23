package maws

import (
	"bufio"
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/httphead"
	"github.com/null-enjoyer/maws/internal/pmd"
)

// captureConn records every byte written to it
type captureConn struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *captureConn) Read([]byte) (int, error) { return 0, io.EOF }
func (c *captureConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}
func (c *captureConn) Close() error                     { return nil }
func (c *captureConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *captureConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *captureConn) SetDeadline(time.Time) error      { return nil }
func (c *captureConn) SetReadDeadline(time.Time) error  { return nil }
func (c *captureConn) SetWriteDeadline(time.Time) error { return nil }

func (c *captureConn) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.buf.Bytes()...)
}

func newCaptureServer(compression bool, f FlateFactory) (*Conn, *captureConn) {
	cc := &captureConn{}
	return newConn(cc, bufio.NewReader(cc), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    compression,
		flateFactory:   f,
	}), cc
}

// writeMessageBytes is the wire image WriteMessage produces for one message
func writeMessageBytes(t *testing.T, compression bool, f FlateFactory, level int, typ MessageType, data []byte) []byte {
	t.Helper()
	c, cc := newCaptureServer(compression, f)
	c.compressionLevel = level
	if err := c.WriteMessage(typ, data); err != nil {
		t.Fatalf("WriteMessage: %v", err)
	}
	return cc.bytes()
}

// countFactory counts compressions and injects failures. Pointers keep
// instances distinct
type countFactory struct {
	level      int // flate level used when non-zero, ignoring the requested one
	writes     atomic.Int64
	failNew    atomic.Bool
	failWrite  atomic.Bool
	panicWrite atomic.Bool
	delay      time.Duration // stretches each compression so concurrent callers overlap
}

var errInjected = errors.New("injected compressor failure")

func (f *countFactory) NewFlateWriter(level int) (FlateWriter, error) {
	if f.failNew.Load() {
		return nil, errInjected
	}
	if f.level != 0 {
		level = f.level
	}
	fw, err := flate.NewWriter(io.Discard, level)
	if err != nil {
		return nil, err
	}
	return &countWriter{fw: fw, f: f}, nil
}

type countWriter struct {
	fw *flate.Writer
	f  *countFactory
}

func (w *countWriter) Reset(dst io.Writer) { w.fw.Reset(dst) }
func (w *countWriter) Flush() error        { return w.fw.Flush() }
func (w *countWriter) Write(p []byte) (int, error) {
	w.f.writes.Add(1)
	time.Sleep(w.f.delay)
	if w.f.panicWrite.Load() {
		panic(errInjected)
	}
	if w.f.failWrite.Load() {
		return 0, errInjected
	}
	return w.fw.Write(p)
}

// sliceFactory is not comparable, so every connection gets its own codec pool
type sliceFactory struct {
	counter []*atomic.Int64
}

func (f sliceFactory) NewFlateWriter(level int) (FlateWriter, error) {
	cf := &countFactory{}
	w, err := cf.NewFlateWriter(level)
	if err != nil {
		return nil, err
	}
	return &sliceWriter{FlateWriter: w, n: f.counter[0]}, nil
}

type sliceWriter struct {
	FlateWriter
	n *atomic.Int64
}

func (w *sliceWriter) Write(p []byte) (int, error) {
	w.n.Add(1)
	return w.FlateWriter.Write(p)
}

// echoUpgradeServerFunc upgrades each request, runs fn, then reads until the
// peer goes away
func echoUpgradeServerFunc(t *testing.T, compression bool, fn func(c *Conn)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := &Upgrader{OriginPatterns: []string{"*"}, Compression: compression}
		c, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.CloseNow()
		fn(c)
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func preparedText(n int) []byte {
	pat := []byte(`{"id":12345,"name":"prepared","tags":["a","b","c"],"ok":true} `)
	out := make([]byte, 0, n)
	for len(out) < n {
		out = append(out, pat...)
	}
	return out[:n]
}

// preparedWords is compressible text whose output depends on the level
func preparedWords(n int) []byte {
	words := strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau")
	r := preparedRandom(n)
	out := make([]byte, 0, n+16)
	for i := 0; len(out) < n; i++ {
		out = append(out, words[int(r[i])%len(words)]...)
		out = append(out, ' ')
	}
	return out[:n]
}

func preparedRandom(n int) []byte {
	b := make([]byte, n)
	x := uint32(2463534242)
	for i := range b {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		b[i] = byte(x)
	}
	return b
}

func mustPrepare(t *testing.T, typ MessageType, data []byte) *PreparedMessage {
	t.Helper()
	m, err := NewPreparedMessage(typ, data)
	if err != nil {
		t.Fatalf("NewPreparedMessage: %v", err)
	}
	return m
}

// TestPreparedMatchesWriteMessage checks header, RSV1, opcode, length encoding
// and the skip-if-not-smaller policy against WriteMessage
func TestPreparedMatchesWriteMessage(t *testing.T) {
	sizes := []int{0, 1, 125, 126, 4096, 65535, 65536, 70000}
	for _, compression := range []bool{false, true} {
		for _, typ := range []MessageType{Text, Binary} {
			for _, gen := range []func(int) []byte{preparedText, preparedRandom} {
				for _, n := range sizes {
					data := gen(n)
					want := writeMessageBytes(t, compression, nil, defaultCompressionLevel, typ, data)
					m := mustPrepare(t, typ, data)
					for range 2 {
						c, cc := newCaptureServer(compression, nil)
						if err := c.WritePreparedMessage(m); err != nil {
							t.Fatalf("WritePreparedMessage: %v", err)
						}
						if got := cc.bytes(); !bytes.Equal(got, want) {
							t.Fatalf("compression=%v typ=%v n=%d: prepared wire differs from WriteMessage (%d vs %d bytes)",
								compression, typ, n, len(got), len(want))
						}
					}
				}
			}
		}
	}
}

func TestPreparedCompressedFrameBits(t *testing.T) {
	data := preparedText(4096)
	m := mustPrepare(t, Binary, data)
	c, cc := newCaptureServer(true, nil)
	if err := c.WritePreparedMessage(m); err != nil {
		t.Fatal(err)
	}
	h, payload := readFrame(t, bufio.NewReader(bytes.NewReader(cc.bytes())))
	if !h.FIN || !h.RSV1 || h.RSV2 || h.RSV3 || h.Opcode != frame.OpBinary || h.Masked {
		t.Fatalf("header %+v, want FIN RSV1 binary unmasked", h)
	}
	out, err := pmd.Decompress(nil, payload, 0)
	if err != nil || !bytes.Equal(out, data) {
		t.Fatalf("inflate: err %v, equal %v", err, bytes.Equal(out, data))
	}

	random := preparedRandom(4096)
	c, cc = newCaptureServer(true, nil)
	if err := c.WritePreparedMessage(mustPrepare(t, Text, random)); err != nil {
		t.Fatal(err)
	}
	h, payload = readFrame(t, bufio.NewReader(bytes.NewReader(cc.bytes())))
	if h.RSV1 || h.Opcode != frame.OpText || !bytes.Equal(payload, random) {
		t.Fatalf("incompressible payload: header %+v, want raw text", h)
	}
}

func TestPreparedCopiesPayload(t *testing.T) {
	data := preparedText(1000)
	orig := append([]byte(nil), data...)
	m := mustPrepare(t, Text, data)
	for i := range data {
		data[i] = 'x'
	}
	for _, compression := range []bool{false, true} {
		want := writeMessageBytes(t, compression, nil, defaultCompressionLevel, Text, orig)
		c, cc := newCaptureServer(compression, nil)
		if err := c.WritePreparedMessage(m); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(cc.bytes(), want) {
			t.Fatalf("compression=%v: caller mutation reached the prepared frame", compression)
		}
	}
}

func TestPreparedRejectsClientAndInvalid(t *testing.T) {
	cc := &captureConn{}
	client := newConn(cc, bufio.NewReader(cc), false, connOpts{maxMessageSize: defaultMaxMessageSize})
	m := mustPrepare(t, Text, []byte("hello"))
	if err := client.WritePreparedMessage(m); !errors.Is(err, errPreparedClient) {
		t.Fatalf("client write: %v, want errPreparedClient", err)
	}
	if len(cc.bytes()) != 0 {
		t.Fatal("client wrote bytes")
	}
	// The client stays usable
	if err := client.WriteMessage(Text, []byte("ok")); err != nil {
		t.Fatalf("client WriteMessage after rejection: %v", err)
	}

	server, scc := newCaptureServer(false, nil)
	for _, bad := range []*PreparedMessage{nil, {}} {
		if err := server.WritePreparedMessage(bad); !errors.Is(err, errPreparedInvalid) {
			t.Fatalf("invalid message: %v", err)
		}
	}
	if len(scc.bytes()) != 0 {
		t.Fatal("invalid message wrote bytes")
	}
	if _, err := NewPreparedMessage(MessageType(9), nil); !errors.Is(err, errBadMessageType) {
		t.Fatalf("bad type: %v", err)
	}
}

func TestPreparedFinishesOpenWriter(t *testing.T) {
	for _, compression := range []bool{false, true} {
		c, cc := newCaptureServer(compression, nil)
		w, err := c.NextWriter(Text)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte("first")); err != nil {
			t.Fatal(err)
		}
		if err := c.WritePreparedMessage(mustPrepare(t, Binary, []byte("second"))); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte("late")); !errors.Is(err, errWriteClosed) {
			t.Fatalf("stale writer Write: %v, want errWriteClosed", err)
		}
		if err := w.Close(); !errors.Is(err, errWriteClosed) {
			t.Fatalf("stale writer Close: %v, want errWriteClosed", err)
		}
		r := bufio.NewReader(bytes.NewReader(cc.bytes()))
		want := []struct {
			op   frame.Opcode
			data string
		}{{frame.OpText, "first"}, {frame.OpBinary, "second"}}
		for _, wf := range want {
			h, payload := readFrame(t, r)
			if h.RSV1 {
				if payload, err = pmd.Decompress(nil, payload, 0); err != nil {
					t.Fatal(err)
				}
			}
			if !h.FIN || h.Opcode != wf.op || string(payload) != wf.data {
				t.Fatalf("compression=%v: frame %+v %q, want %v %q", compression, h, payload, wf.op, wf.data)
			}
		}
		if r.Buffered() != 0 {
			t.Fatalf("compression=%v: trailing bytes after the prepared frame", compression)
		}
	}
}

func TestPreparedCloseAndDeadline(t *testing.T) {
	m := mustPrepare(t, Text, preparedText(64))

	server, peer := rawPair(t)
	if err := server.Close(StatusNormalClosure, ""); err != nil {
		t.Fatal(err)
	}
	if err := server.WritePreparedMessage(m); !errors.Is(err, errCloseSent) {
		t.Fatalf("after Close: %v, want errCloseSent", err)
	}
	_ = peer

	server, _ = rawPair(t)
	_ = server.CloseNow()
	if err := server.WritePreparedMessage(m); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("after CloseNow: %v, want net.ErrClosed", err)
	}

	server, _ = rawPair(t)
	if err := server.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	err := server.WritePreparedMessage(m)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("past deadline: %v, want deadline exceeded", err)
	}
	// A failed transport write is sticky, as for WriteMessage
	_ = server.SetWriteDeadline(time.Time{})
	if err2 := server.WriteMessage(Text, []byte("x")); err2 == nil {
		t.Fatal("write after a failed prepared write succeeded")
	}
}

// TestPreparedTCPRoundTrip reads prepared messages through maws clients over
// TCP, with and without negotiated compression, interleaved with WriteMessage
func TestPreparedTCPRoundTrip(t *testing.T) {
	for _, compression := range []bool{false, true} {
		srv := echoUpgradeServerFunc(t, compression, func(c *Conn) {
			msgs := []*PreparedMessage{
				mustPrepare(t, Text, preparedText(10000)),
				mustPrepare(t, Binary, preparedRandom(70000)),
				mustPrepare(t, Text, nil),
			}
			for _, m := range msgs {
				if err := c.WritePreparedMessage(m); err != nil {
					t.Errorf("WritePreparedMessage: %v", err)
				}
				if err := c.WriteMessage(Binary, []byte("between")); err != nil {
					t.Errorf("WriteMessage: %v", err)
				}
			}
		})
		d := &Dialer{Compression: compression}
		client, _, err := d.Dial(t.Context(), httpToWS(srv.URL))
		if err != nil {
			t.Fatal(err)
		}
		want := []struct {
			typ  MessageType
			data []byte
		}{
			{Text, preparedText(10000)}, {Binary, []byte("between")},
			{Binary, preparedRandom(70000)}, {Binary, []byte("between")},
			{Text, nil}, {Binary, []byte("between")},
		}
		_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
		for i, w := range want {
			typ, got, err := client.ReadMessage()
			if err != nil {
				t.Fatalf("compression=%v read %d: %v", compression, i, err)
			}
			if typ != w.typ || !bytes.Equal(got, w.data) {
				t.Fatalf("compression=%v message %d: type %v len %d, want %v len %d", compression, i, typ, len(got), w.typ, len(w.data))
			}
		}
		_ = client.CloseNow()
	}
}

func TestPreparedCompressesOncePerKey(t *testing.T) {
	f := &countFactory{}
	data := preparedText(8192)
	want := writeMessageBytes(t, true, f, defaultCompressionLevel, Text, data)
	f.writes.Store(0)
	m := mustPrepare(t, Text, data)
	for range 8 {
		c, cc := newCaptureServer(true, f)
		if err := c.WritePreparedMessage(m); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(cc.bytes(), want) {
			t.Fatal("prepared wire differs from WriteMessage")
		}
	}
	if n := f.writes.Load(); n != 1 {
		t.Fatalf("compressions = %d, want 1", n)
	}
	// Uncompressed peers share the raw frame and never compress
	c, _ := newCaptureServer(false, f)
	if err := c.WritePreparedMessage(m); err != nil {
		t.Fatal(err)
	}
	if n := f.writes.Load(); n != 1 {
		t.Fatalf("compressions after a raw peer = %d, want 1", n)
	}
}

// TestPreparedCodecIdentity keeps output from distinct factory instances and
// levels apart, even when they share a type
func TestPreparedCodecIdentity(t *testing.T) {
	data := preparedWords(16 << 10)
	fa := &countFactory{level: flate.BestSpeed}
	fb := &countFactory{level: flate.HuffmanOnly}
	type peer struct {
		f     FlateFactory
		level int
	}
	peers := []peer{{fa, 1}, {fb, 1}, {nil, 1}, {nil, flate.BestCompression}, {fa, 1}, {fb, 1}}
	wants := make([][]byte, len(peers))
	for i, p := range peers {
		wants[i] = writeMessageBytes(t, true, p.f, p.level, Binary, data)
	}
	if bytes.Equal(wants[0], wants[1]) || bytes.Equal(wants[2], wants[3]) {
		t.Fatalf("test codecs do not produce distinct output: a/b %v, level 1/9 %v",
			bytes.Equal(wants[0], wants[1]), bytes.Equal(wants[2], wants[3]))
	}
	fa.writes.Store(0)
	fb.writes.Store(0)
	m := mustPrepare(t, Binary, data)
	for i, p := range peers {
		c, cc := newCaptureServer(true, p.f)
		c.compressionLevel = p.level
		if err := c.WritePreparedMessage(m); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(cc.bytes(), wants[i]) {
			t.Fatalf("peer %d received another codec's frame", i)
		}
	}
	if fa.writes.Load() != 1 || fb.writes.Load() != 1 {
		t.Fatalf("compressions a=%d b=%d, want 1 each", fa.writes.Load(), fb.writes.Load())
	}
}

// TestPreparedCacheBounded fills every slot, then checks further codecs still
// get correct frames by compressing per write without growing the message
func TestPreparedCacheBounded(t *testing.T) {
	data := preparedText(4096)
	m := mustPrepare(t, Text, data)
	factories := make([]*countFactory, preparedDeflateSlots+2)
	for i := range factories {
		factories[i] = &countFactory{}
	}
	for round := range 3 {
		for _, f := range factories {
			want := writeMessageBytes(t, true, f, defaultCompressionLevel, Text, data)
			c, cc := newCaptureServer(true, f)
			if err := c.WritePreparedMessage(m); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(cc.bytes(), want) {
				t.Fatalf("round %d: wrong frame", round)
			}
		}
	}
	for i, f := range factories {
		// Each round adds one WriteMessage reference compression per factory
		want := int64(3 + 1)
		if i >= preparedDeflateSlots {
			want = 3 + 3
		}
		if n := f.writes.Load(); n != want {
			t.Fatalf("factory %d compressions = %d, want %d", i, n, want)
		}
	}
	filled := 0
	for i := range m.slots {
		if m.slots[i].out.Load() != nil {
			filled++
		}
	}
	if filled != preparedDeflateSlots {
		t.Fatalf("filled slots = %d", filled)
	}
}

func TestPreparedUnsharedFactory(t *testing.T) {
	var n atomic.Int64
	f := sliceFactory{counter: []*atomic.Int64{&n}}
	data := preparedText(4096)
	want := writeMessageBytes(t, true, f, defaultCompressionLevel, Text, data)
	n.Store(0)
	m := mustPrepare(t, Text, data)
	for range 5 {
		c, cc := newCaptureServer(true, f)
		if c.flatePool.Shared() {
			t.Fatal("non-comparable factory resolved to a shared pool")
		}
		if err := c.WritePreparedMessage(m); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(cc.bytes(), want) {
			t.Fatal("wrong frame")
		}
	}
	if n.Load() != 5 {
		t.Fatalf("compressions = %d, want one per write", n.Load())
	}
	for i := range m.slots {
		if m.slots[i].claimed {
			t.Fatal("unshared pool claimed a cache slot")
		}
	}
}

func TestPreparedFailedCompression(t *testing.T) {
	data := preparedText(4096)
	good := &countFactory{}
	bad := &countFactory{}
	want := writeMessageBytes(t, true, bad, defaultCompressionLevel, Text, data)
	m := mustPrepare(t, Text, data)

	check := func(f *countFactory, wantErr bool) {
		t.Helper()
		c, cc := newCaptureServer(true, f)
		err := c.WritePreparedMessage(m)
		if wantErr {
			if !errors.Is(err, errInjected) {
				t.Fatalf("err = %v, want injected", err)
			}
			if len(cc.bytes()) != 0 {
				t.Fatal("failed compression wrote bytes")
			}
			// Not sticky: the connection still writes
			if err := c.WriteMessage(Binary, nil); err != nil {
				t.Fatalf("WriteMessage after compression failure: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(cc.bytes(), want) {
			t.Fatal("wrong frame")
		}
	}

	bad.failWrite.Store(true)
	check(bad, true)
	check(good, false)
	bad.failWrite.Store(false)

	// A factory with no pooled writer fails to construct one
	fresh := &countFactory{}
	fresh.failNew.Store(true)
	check(fresh, true)
	fresh.failNew.Store(false)
	check(fresh, false)

	bad.panicWrite.Store(true)
	func() {
		defer func() {
			if r := recover(); r != errInjected {
				t.Fatalf("recover = %v", r)
			}
		}()
		c, _ := newCaptureServer(true, bad)
		_ = c.WritePreparedMessage(m)
	}()
	bad.panicWrite.Store(false)

	// The failures cached nothing, so the same key now compresses and caches
	bad.writes.Store(0)
	check(bad, false)
	check(bad, false)
	if n := bad.writes.Load(); n != 1 {
		t.Fatalf("compressions after recovery = %d, want 1", n)
	}
}

func TestPreparedConcurrentFirstUse(t *testing.T) {
	f := &countFactory{}
	data := preparedText(32 << 10)
	want := writeMessageBytes(t, true, f, defaultCompressionLevel, Binary, data)
	wantRaw := writeMessageBytes(t, false, nil, defaultCompressionLevel, Binary, data)
	f.writes.Store(0)
	f.delay = 20 * time.Millisecond
	m := mustPrepare(t, Binary, data)
	const n = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			c, cc := newCaptureServer(i%4 != 0, f)
			<-start
			if err := c.WritePreparedMessage(m); err != nil {
				errs <- err
				return
			}
			w := want
			if i%4 == 0 {
				w = wantRaw
			}
			if !bytes.Equal(cc.bytes(), w) {
				errs <- errors.New("wrong frame")
			}
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := f.writes.Load(); got != 1 {
		t.Fatalf("compressions = %d, want 1", got)
	}
}

// TestPreparedWireConditionFixed pins the negotiation the compressed-frame
// cache relies on: no server context takeover and the full server window
func TestPreparedWireConditionFixed(t *testing.T) {
	offers := []string{
		"permessage-deflate",
		"permessage-deflate; client_max_window_bits",
		"permessage-deflate; client_max_window_bits=10",
		"permessage-deflate; server_max_window_bits=15",
		"permessage-deflate; server_no_context_takeover; client_no_context_takeover",
		"permessage-deflate; server_max_window_bits=9, permessage-deflate",
	}
	for _, offer := range offers {
		exts, err := httphead.ParseExtensions([]string{offer})
		if err != nil {
			t.Fatalf("%q: %v", offer, err)
		}
		resp, ok := negotiateCompression(exts)
		if !ok {
			t.Fatalf("%q: not negotiated", offer)
		}
		if !strings.Contains(resp, "server_no_context_takeover") || strings.Contains(resp, "server_max_window_bits") {
			t.Fatalf("%q: response %q allows takeover or a reduced server window", offer, resp)
		}
	}
	exts, _ := httphead.ParseExtensions([]string{"permessage-deflate; server_max_window_bits=10"})
	if _, ok := negotiateCompression(exts); ok {
		t.Fatal("a reduced server window was accepted")
	}
}

// TestPreparedAllocs pins the cached write to zero allocations and a first use
// to the message, its compressed frame and the cache entry
func TestPreparedAllocs(t *testing.T) {
	data := preparedText(64 << 10)
	for _, compression := range []bool{false, true} {
		c, cc := newCaptureServer(compression, nil)
		m := mustPrepare(t, Text, data)
		_ = c.WritePreparedMessage(m)
		assertAllocs(t, fmt.Sprintf("cached/compression=%v", compression), 0, func() {
			cc.mu.Lock()
			cc.buf.Reset()
			cc.mu.Unlock()
			if err := c.WritePreparedMessage(m); err != nil {
				t.Fatal(err)
			}
		})
	}
	// Each round prepares a new message, so the pooled compression scratch
	// must go back for the next round to reuse
	data = preparedText(256 << 10)
	c, cc := newCaptureServer(true, nil)
	assertAllocs(t, "first-use", 4, func() {
		cc.mu.Lock()
		cc.buf.Reset()
		cc.mu.Unlock()
		m, err := NewPreparedMessage(Text, data)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.WritePreparedMessage(m); err != nil {
			t.Fatal(err)
		}
	})
}

// TestPreparedCloseNowDuringCompression closes the transport while the first
// compression runs. Nothing may be written after the close
func TestPreparedCloseNowDuringCompression(t *testing.T) {
	f := &countFactory{delay: 50 * time.Millisecond}
	c, cc := newCaptureServer(true, f)
	m := mustPrepare(t, Text, preparedText(4096))
	done := make(chan error, 1)
	go func() { done <- c.WritePreparedMessage(m) }()
	for f.writes.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	_ = c.CloseNow()
	if err := <-done; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("err = %v, want net.ErrClosed", err)
	}
	if n := len(cc.bytes()); n != 0 {
		t.Fatalf("%d bytes written after CloseNow", n)
	}
}
