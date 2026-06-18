package ws

// Slice 4 — integration: the deflate ECHO allocation gate (the gap this feature
// closes) and the active-then-idle DoS probe (R3, which the standard idle workload
// cannot see).
//
// The echo cycle wires a real server *Conn (deflate negotiated) behind a
// proto.Parser via a Sink that re-emits the decompressed body compressed —
// exercising ALL THREE mid-band buffers in one pass: compBuf (parser, compressed
// input), inflated (parser, decompressed output), and writeCompBuf (Conn,
// compressed echo output). The transport implements frameWriter (zero-copy
// [header][payload] writev), exactly as the epoll Engine's engineNetConn does, so
// the measured allocation profile matches the benchmarked Engine path (no pooled
// framing buffer on the ≥32 KiB writev path).

import (
	"bufio"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/nickeodash/maws/internal/frame"
	"github.com/nickeodash/maws/internal/pmd"
	"github.com/nickeodash/maws/internal/pool"
	"github.com/nickeodash/maws/internal/proto"
)

// frameDiscardConn is a discarding transport that ALSO implements frameWriter, so
// a ≥32 KiB server data frame takes the zero-copy writev path (no framing pool.Get)
// — mirroring the Engine's engineNetConn rather than the blocking single-buffer
// path. Reads report EOF; writes discard.
type frameDiscardConn struct{ nopConn }

func (frameDiscardConn) writeFrame(header, payload []byte) (int, error) {
	return len(header) + len(payload), nil
}

// echoSink decompresses-then-recompresses: proto.Parser hands it the inflated body
// and it writes it straight back out compressed through the Conn, the same
// round-trip the Engine echo handler performs.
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

// newDeflateEchoConn builds a server-role *Conn with permessage-deflate enabled,
// whose transport is a discarding frameWriter (Engine-equivalent write path).
func newDeflateEchoConn() *Conn {
	return newConn(frameDiscardConn{}, bufio.NewReaderSize(nopConn{}, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
}

// incompressible returns n deterministic pseudo-random bytes (an xorshift stream)
// so deflate emits STORED blocks and the compressed body is ~n — the
// incompressible "random" corpus that crosses every mid threshold.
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

// compressedClientFrame builds a single masked RSV1 permessage-deflate Binary
// frame carrying the deflated body of payload (what a client sends a server).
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

// runDeflateEchoAlloc drives a warmed deflate echo cycle and asserts its
// steady-state allocation count is <= want.
func runDeflateEchoAlloc(t *testing.T, name string, payload []byte, want float64) {
	t.Helper()
	c := newDeflateEchoConn()
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: true})
	sink := echoSink{c: c, t: t}
	tmpl := compressedClientFrame(payload)
	scratch := make([]byte, len(tmpl))
	step := func() {
		copy(scratch, tmpl) // the parser unmasks in place; refresh each iteration (0-alloc copy)
		if _, err := p.Parse(scratch, sink); err != nil {
			t.Fatalf("%s: parse: %v", name, err)
		}
	}
	// Warm the pool, inflatedHint and the codec sync.Pools (>=2 so both mid classes
	// — compBuf/writeCompBuf share the larger class, inflated the smaller — are warm).
	step()
	step()
	assertAllocs(t, name, want, step)
}

// TestDeflateEchoAllocs is the R1 gap gate (large sizes drop to gws-class) and the
// R2 won-band gate (<=64 KiB stays at the 0-alloc floor, pool never engages).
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
	// Large band: must be gws-class (gws ~12.7 at 128 KiB; today maws ~30/39/58).
	for _, S := range []int{128 << 10, 256 << 10, 1 << 20} {
		for _, c := range corpora {
			runDeflateEchoAlloc(t, "large/"+c.name+"/"+itoa(S), c.gen(S), 13)
		}
	}
	// Won band: <=64 KiB must NOT engage the pool and must stay <=1 alloc (the hard
	// 0 with codec-pool jitter absorbed; the bench gate is the hard 0).
	for _, S := range []int{1 << 10, 16 << 10, 64 << 10} {
		for _, c := range corpora {
			runDeflateEchoAlloc(t, "small/"+c.name+"/"+itoa(S), c.gen(S), 1)
		}
	}
}

// TestDeflateEchoBufferIsolation proves the precise claim of this feature — the
// three mid buffers (compBuf, inflated, writeCompBuf, each 128 KiB..2 MiB) are
// FULLY pooled: ZERO buffer bytes are allocated per echo. The proof is bytes/op,
// not alloc COUNT: with GC disabled the codec sync.Pools never clear, so the only
// thing that could allocate a 128 KiB+ region per op is an un-pooled mid buffer.
// We measure TotalAlloc/op over a steady GC-off loop and require it to stay far
// below one mid class (MinMid = 128 KiB) — any retained-then-regrown buffer would
// blow this by ≥131072 bytes/op. (The residual is a single 16-byte tiny
// allocation in the deflate codec path, invisible to the heap profiler and
// orders of magnitude below a buffer — so an alloc-COUNT assertion is the wrong
// instrument here; bytes/op is the buffer-isolation gate.)
func TestDeflateEchoBufferIsolation(t *testing.T) {
	if raceEnabled {
		t.Skip("bytes/op buffer-isolation measurement is unreliable under -race (forces codec sync.Pool rebuild despite GC off)")
	}
	old := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(old)
	// A buffer regrow would add ≥ MinMid (131072) bytes/op; the codec residual is
	// 16 B/op. 4 KiB is comfortably between the two, so this catches any un-pooled
	// mid buffer while tolerating the tiny codec allocation.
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
			for i := 0; i < 64; i++ { // warm well past every cold grow/codec build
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
				t.Errorf("gcoff %s/%d: %.0f bytes/op exceeds %d — a mid buffer (>=%d B) was allocated, not pooled",
					corpus.name, S, bytesPerOp, maxBytesPerOp, pool.MinMid)
			}
		}
	}
}

// echoPipe is one independent server-side deflate echo pipeline (Parser + Conn),
// standing in for one connection in the active-then-idle DoS probe.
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

// TestDeflateActiveThenIdleProbe is the R3 DoS gate the standard idle workload
// cannot see: it sends ONE >=128 KiB deflate message per connection, lets every
// message fully DELIVER (returning all three mid buffers to the pool), and asserts
// against the EXACT pool counters that retained scratch is (a) bounded by the fixed
// pool budget and (b) FLAT in N. The pool counters are the gate (HeapInuse is a
// heap-noise-dominated sanity check only): a budget-capped pool keeps retained
// bounded regardless of N, whereas raising the per-conn shrink threshold (family c)
// would grow it ~N×128 KiB+ as each conn pins its peak buffer.
//
// The retained-bytes gate is the post-delivery (completed-message) bound. The
// in-flight pin of a STALLED, mid-body message is the separate F1 path, asserted at
// the proto.Parser level by TestDeflateStalledMidBodyBoundedPin (bounded by
// min(ReadLimit, MaxMid)·N) — a unit test there can read the checked-out buffer
// size directly, which package ws cannot.
func TestDeflateActiveThenIdleProbe(t *testing.T) {
	if testing.Short() {
		t.Skip("active-then-idle probe builds thousands of conns; skipped in -short")
	}
	const fixedBudget = (384 + 256) << 20 // bigBudget + midBudget = 640 MiB

	heapInuse := func() uint64 {
		runtime.GC()
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapInuse
	}
	// retained is the EXACT pooled scratch held across both free-lists — the gate.
	retained := func() int64 { return pool.MidRetainedBytes() + pool.BigRetainedBytes() }

	// active builds N pipes, sends and fully delivers one 128 KiB deflate message per
	// pipe (so every mid buffer is returned to the pool), then returns the settled
	// HeapInuse, the pooled-retained snapshot, and the live pipes (kept from GC).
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
		// idle floor: N pipes that never send (each pins zero mid bytes).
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

	// PRIMARY gate: exact pooled retention is bounded by the fixed budget, for any N.
	if rSmall > fixedBudget {
		t.Errorf("N=1000 retained pooled scratch %d exceeds fixed budget %d", rSmall, fixedBudget)
	}
	if rLarge > fixedBudget {
		t.Errorf("N=4000 retained pooled scratch %d exceeds fixed budget %d", rLarge, fixedBudget)
	}
	// PRIMARY gate: retained is FLAT in N. Family (c) (per-conn peak pinning) would
	// scale retained by ~N×128 KiB between the two N (~384 MiB across +3000 conns);
	// a budget-capped pool keeps it within one mid class's worth of slack.
	const retainedFlatSlack = pool.MinMid // one class; family (c) would blow this ~3000x
	if growth := rLarge - rSmall; growth < 0 {
		growth = -growth
	} else if growth > retainedFlatSlack {
		t.Errorf("retained pooled scratch grew %d bytes from N=1000 to N=4000 (>%d): not flat in N — per-conn peak pinning?", growth, retainedFlatSlack)
	}

	// SANITY only (heap-noise-dominated; NOT the gate): the active-minus-idle heap
	// delta stays under the fixed budget. Negative deltas (idle heap above active
	// after GC) are not a failure — the pool-counter gate above is authoritative.
	if dSmall > fixedBudget {
		t.Logf("note: N=1000 heap delta %d above budget %d (heap noise; pool gate is authoritative)", dSmall, fixedBudget)
	}
	if dLarge > fixedBudget {
		t.Logf("note: N=4000 heap delta %d above budget %d (heap noise; pool gate is authoritative)", dLarge, fixedBudget)
	}
	runtime.KeepAlive(pSmall)
	runtime.KeepAlive(pLarge)
}
