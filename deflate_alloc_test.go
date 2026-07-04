package maws

import (
	"bufio"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
	"github.com/null-enjoyer/maws/internal/proto"
)

type frameDiscardConn struct{ nopConn }

func (frameDiscardConn) writeFrame(header, payload []byte) (int, error) {
	return len(header) + len(payload), nil
}

type echoSink struct {
	c *Conn
	t *testing.T
}

func (s echoSink) Message(typ proto.MessageType, data []byte) error {
	if err := s.c.WriteMessage(MessageType(typ), data); err != nil {
		s.t.Fatalf("echo write: %v", err)
	}
	return nil
}
func (s echoSink) Control(proto.Opcode, []byte) error { return nil }

func newDeflateEchoConn() *Conn {
	return newConn(frameDiscardConn{}, bufio.NewReaderSize(nopConn{}, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
}

func incompressible(n int) []byte {
	b := make([]byte, n)
	x := uint64(0x9e3779b97f4a7c15)
	for i := range b {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = byte(x)
	}
	return b
}

func compressedClientFrame(payload []byte) []byte {
	body, err := pmd.Compress(nil, payload, defaultCompressionLevel)
	if err != nil {
		panic(err)
	}
	h := frame.Header{FIN: true, RSV1: true, Opcode: frame.OpBinary, Length: int64(len(body)), Masked: true, MaskKey: testMaskKey}
	var hb [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hb[:], h)
	if err != nil {
		panic(err)
	}
	out := append([]byte(nil), hb[:n]...)
	mb := append([]byte(nil), body...)
	frame.Mask(testMaskKey, 0, mb)
	return append(out, mb...)
}

func runDeflateEchoAlloc(t *testing.T, name string, payload []byte, want float64) {
	t.Helper()
	c := newDeflateEchoConn()
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: true})
	sink := echoSink{c: c, t: t}
	tmpl := compressedClientFrame(payload)
	scratch := make([]byte, len(tmpl))
	step := func() {
		copy(scratch, tmpl)
		if _, err := p.Parse(scratch, sink); err != nil {
			t.Fatalf("%s: parse: %v", name, err)
		}
	}
	step()
	step()
	assertAllocs(t, name, want, step)
}

func TestDeflateEchoAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation-count measurement is unreliable under -race (codec sync.Pool churn)")
	}
	corpora := []struct {
		name string
		gen  func(int) []byte
	}{
		{"random", incompressible},
		{"json", makeCompressible},
	}
	for _, S := range []int{128 << 10, 256 << 10, 1 << 20} {
		for _, c := range corpora {
			runDeflateEchoAlloc(t, "large/"+c.name+"/"+itoa(S), c.gen(S), 13)
		}
	}
	for _, S := range []int{1 << 10, 16 << 10, 64 << 10} {
		for _, c := range corpora {
			runDeflateEchoAlloc(t, "small/"+c.name+"/"+itoa(S), c.gen(S), 1)
		}
	}
}

func TestDeflateEchoBufferIsolation(t *testing.T) {
	if raceEnabled {
		t.Skip("bytes/op buffer-isolation measurement is unreliable under -race (forces codec sync.Pool rebuild despite GC off)")
	}
	old := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(old)
	const maxBytesPerOp = 4 << 10
	for _, S := range []int{128 << 10, 256 << 10, 1 << 20} {
		for _, corpus := range []struct {
			name string
			gen  func(int) []byte
		}{{"random", incompressible}, {"json", makeCompressible}} {
			c := newDeflateEchoConn()
			p := proto.NewParser(proto.Config{IsServer: true, Deflate: true})
			sink := echoSink{c: c, t: t}
			tmpl := compressedClientFrame(corpus.gen(S))
			scratch := make([]byte, len(tmpl))
			step := func() {
				copy(scratch, tmpl)
				if _, err := p.Parse(scratch, sink); err != nil {
					t.Fatalf("parse: %v", err)
				}
			}
			for i := 0; i < 64; i++ {
				step()
			}
			const N = 4000
			var a, b runtime.MemStats
			runtime.ReadMemStats(&a)
			for i := 0; i < N; i++ {
				step()
			}
			runtime.ReadMemStats(&b)
			bytesPerOp := float64(b.TotalAlloc-a.TotalAlloc) / N
			t.Logf("gcoff %s/%d: %.1f bytes/op, %.4f mallocs/op", corpus.name, S, bytesPerOp, float64(b.Mallocs-a.Mallocs)/N)
			if bytesPerOp > maxBytesPerOp {
				t.Errorf("gcoff %s/%d: %.0f bytes/op exceeds %d - a mid buffer (>=%d B) was allocated, not pooled",
					corpus.name, S, bytesPerOp, maxBytesPerOp, pool.MinMid)
			}
		}
	}
}

type echoPipe struct {
	c    *Conn
	p    *proto.Parser
	sink echoSink
}

func newEchoPipe(t *testing.T) *echoPipe {
	c := newDeflateEchoConn()
	return &echoPipe{
		c:    c,
		p:    proto.NewParser(proto.Config{IsServer: true, Deflate: true}),
		sink: echoSink{c: c, t: t},
	}
}

func TestDeflateActiveThenIdleProbe(t *testing.T) {
	if testing.Short() {
		t.Skip("active-then-idle probe builds thousands of conns; skipped in -short")
	}
	const fixedBudget = (384 + 256) << 20

	heapInuse := func() uint64 {
		runtime.GC()
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapInuse
	}
	retained := func() int64 { return pool.MidRetainedBytes() + pool.BigRetainedBytes() }

	active := func(N int) (uint64, int64, []*echoPipe) {
		payload := incompressible(128 << 10)
		tmpl := compressedClientFrame(payload)
		pipes := make([]*echoPipe, N)
		for i := range pipes {
			ep := newEchoPipe(t)
			scratch := append([]byte(nil), tmpl...)
			if _, err := ep.p.Parse(scratch, ep.sink); err != nil {
				t.Fatalf("pipe %d parse: %v", i, err)
			}
			pipes[i] = ep
		}
		h := heapInuse()
		return h, retained(), pipes
	}

	measure := func(N int) (heapDelta, ret int64, pipes []*echoPipe) {
		ah, r, ap := active(N)
		idle := make([]*echoPipe, N)
		for i := range idle {
			idle[i] = newEchoPipe(t)
		}
		ih := heapInuse()
		runtime.KeepAlive(idle)
		return int64(ah) - int64(ih), r, ap
	}

	dSmall, rSmall, pSmall := measure(1000)
	dLarge, rLarge, pLarge := measure(4000)
	t.Logf("active-then-idle: N=1000 -> retained=%d heapDelta=%d ; N=4000 -> retained=%d heapDelta=%d (budget %d)",
		rSmall, dSmall, rLarge, dLarge, int64(fixedBudget))

	if rSmall > fixedBudget {
		t.Errorf("N=1000 retained pooled scratch %d exceeds fixed budget %d", rSmall, fixedBudget)
	}
	if rLarge > fixedBudget {
		t.Errorf("N=4000 retained pooled scratch %d exceeds fixed budget %d", rLarge, fixedBudget)
	}
	const retainedFlatSlack = pool.MinMid
	if growth := rLarge - rSmall; growth < 0 {
		growth = -growth
	} else if growth > retainedFlatSlack {
		t.Errorf("retained pooled scratch grew %d bytes from N=1000 to N=4000 (>%d): not flat in N - per-conn peak pinning?", growth, retainedFlatSlack)
	}

	if dSmall > fixedBudget {
		t.Logf("note: N=1000 heap delta %d above budget %d (heap noise; pool gate is authoritative)", dSmall, fixedBudget)
	}
	if dLarge > fixedBudget {
		t.Logf("note: N=4000 heap delta %d above budget %d (heap noise; pool gate is authoritative)", dLarge, fixedBudget)
	}
	runtime.KeepAlive(pSmall)
	runtime.KeepAlive(pLarge)
}
