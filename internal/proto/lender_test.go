package proto

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"
)

// scribbleSink records messages, then overwrites the delivered buffer so a
// buffer still shared with another parser would corrupt its next message.
// check, if set, runs first with the delivered buffer.
type scribbleSink struct {
	recSink
	check func(data []byte)
}

func (s *scribbleSink) Message(typ MessageType, data []byte) error {
	if s.check != nil {
		s.check(data)
	}
	err := s.recSink.Message(typ, data)
	for i := range data {
		data[i] = 0xa5
	}
	return err
}

func lenderStream(r *rand.Rand) []byte {
	var parts [][]byte
	for range 1 + r.IntN(12) {
		size := []int{0, 3, 125, 126, 900, 4 << 10, 20 << 10, 64<<10 - 3, 64 << 10, 64<<10 + 1, 100 << 10}[r.IntN(11)]
		body := make([]byte, size)
		for i := range body {
			body[i] = byte('a' + r.IntN(26))
		}
		op := byte(opBinary)
		if r.IntN(2) == 0 {
			op = opText
		}
		if size > 8 && r.IntN(3) == 0 {
			cut := 1 + r.IntN(size-1)
			parts = append(parts, (wireFrame{fin: false, opcode: op, payload: body[:cut], masked: true}).encode())
			if r.IntN(2) == 0 {
				parts = append(parts, (wireFrame{fin: true, opcode: opPing, payload: []byte("p"), masked: true}).encode())
			}
			parts = append(parts, (wireFrame{fin: true, opcode: opCont, payload: body[cut:], masked: true}).encode())
			continue
		}
		parts = append(parts, (wireFrame{fin: true, opcode: op, payload: body, masked: true}).encode())
	}
	return bytes.Join(parts, nil)
}

func TestLenderSharedAcrossParsersMatchesPrivate(t *testing.T) {
	seeds := uint64(300)
	if raceEnabled {
		seeds = 20
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewPCG(seed, 7))
		const n = 4
		lender := &Lender{}
		streams := make([][]byte, n)
		want := make([]outcome, n)
		parsers := make([]*Parser, n)
		sinks := make([]*scribbleSink, n)
		offsets := make([]int, n)
		for i := range n {
			streams[i] = lenderStream(r)
			want[i] = drive(srv, streams[i], chunkers["randA"])
			cfg := srv
			cfg.Lender = lender
			parsers[i] = NewParser(cfg)
			sinks[i] = &scribbleSink{check: func(data []byte) { auditLender(t, lender, parsers, data) }}
		}
		failed := make([]bool, n)
		for {
			live := 0
			for i := range n {
				if offsets[i] < len(streams[i]) && !failed[i] {
					live++
				}
			}
			if live == 0 {
				break
			}
			i := r.IntN(n)
			if offsets[i] >= len(streams[i]) || failed[i] {
				continue
			}
			step := 1 + r.IntN(40<<10)
			end := min(offsets[i]+step, len(streams[i]))
			chunk := append([]byte(nil), streams[i][offsets[i]:end]...)
			offsets[i] = end
			if _, err := parsers[i].Parse(chunk, sinks[i]); err != nil {
				failed[i] = true
			}
			auditLender(t, lender, parsers)
		}
		for i := range n {
			if failed[i] {
				t.Fatalf("seed %d parser %d failed", seed, i)
			}
			if !eventsEqual(sinks[i].events, want[i].events) {
				t.Fatalf("seed %d parser %d: shared lender output differs", seed, i)
			}
			parsers[i].Close()
		}
		checkLenderEmpty(t, lender, parsers)
	}
}

func TestLenderReturnsBufferAfterDelivery(t *testing.T) {
	var lender Lender
	cfg := srv
	cfg.Lender = &lender
	p := NewParser(cfg)
	defer p.Close()
	body := bytes.Repeat([]byte("x"), 32<<10)
	stream := mc(true, opBinary, body).encode()
	sink := &recSink{}
	half := len(stream) / 2
	if _, err := p.Parse(append([]byte(nil), stream[:half]...), sink); err != nil {
		t.Fatal(err)
	}
	if !p.lent || lender.freeBytes != 0 {
		t.Fatal("partial message did not borrow from the lender")
	}
	if _, err := p.Parse(append([]byte(nil), stream[half:]...), sink); err != nil {
		t.Fatal(err)
	}
	if p.msgBuf != nil || p.lent || lender.freeBytes != 32<<10 {
		t.Fatalf("delivered message kept its buffer: retained %d", lender.freeBytes)
	}
	if len(sink.events) != 1 || !bytes.Equal(sink.events[0].data, body) {
		t.Fatal("message content differs")
	}
}

// auditLender checks l against every parser that shares it: each lent buffer
// is held by exactly one parser, free buffers are distinct, sit in their class
// and are not lent, the counters match, and free plus lent capacity fits the
// quota. detached buffers are being delivered and must
// be neither lent nor free.
func auditLender(t testing.TB, l *Lender, ps []*Parser, detached ...[]byte) {
	t.Helper()
	owner := map[*byte]string{}
	id := func(b []byte) *byte { return &b[:1][0] }
	lent, quota := 0, 0
	for i, p := range ps {
		quota += p.lendQuota
		if p.lendQuota < 0 || p.lendQuota > 1<<lendMaxShift {
			t.Fatalf("parser %d quota %d", i, p.lendQuota)
		}
		if !p.lent {
			continue
		}
		if cap(p.msgBuf) == 0 || p.midRef != nil || p.bigRef != nil {
			t.Fatalf("parser %d: lent buffer cap %d with pooled refs", i, cap(p.msgBuf))
		}
		k := id(p.msgBuf)
		if o, ok := owner[k]; ok {
			t.Fatalf("parser %d: buffer also lent to %s", i, o)
		}
		owner[k] = fmt.Sprintf("parser %d", i)
		lent += cap(p.msgBuf)
	}
	free := 0
	for k, s := range l.free {
		for _, b := range s {
			if cap(b) == 0 || len(b) != 0 || lendClass(cap(b)) != k {
				t.Fatalf("free buffer len %d cap %d in class %d", len(b), cap(b), k)
			}
			if o, ok := owner[id(b)]; ok {
				t.Fatalf("free buffer also held by %s", o)
			}
			owner[id(b)] = "free list"
			free += cap(b)
		}
	}
	for _, b := range detached {
		if cap(b) == 0 {
			continue
		}
		if o, ok := owner[id(b)]; ok {
			t.Fatalf("delivered buffer also held by %s", o)
		}
	}
	if lent != l.lentBytes || free != l.freeBytes || quota != l.quota {
		t.Fatalf("lender counters: lent %d/%d free %d/%d quota %d/%d", l.lentBytes, lent, l.freeBytes, free, l.quota, quota)
	}
	if free+lent > quota {
		t.Fatalf("lender over quota: free=%d lent=%d quota=%d", free, lent, quota)
	}
}

// checkLenderEmpty asserts that the lender holds nothing once every parser
// sharing it has been closed
func checkLenderEmpty(t testing.TB, l *Lender, ps []*Parser) {
	t.Helper()
	auditLender(t, l, ps)
	if l.lentBytes != 0 || l.quota != 0 || l.freeBytes != 0 {
		t.Fatalf("lender not empty: lent=%d quota=%d free=%d", l.lentBytes, l.quota, l.freeBytes)
	}
}

func TestLenderErrorsCloseAndRegrow(t *testing.T) {
	big := bytes.Repeat([]byte("b"), 100<<10)
	text := bytes.Repeat([]byte("t"), 40<<10)
	bad := append(bytes.Repeat([]byte("u"), 30<<10), 0xff, 0xfe)
	cases := map[string][]byte{
		// heap-tier fragment, then a continuation that regrows into the mid pool
		"regrow-mid": cat(mc(false, opBinary, big[:20<<10]).encode(), mc(true, opCont, big[20<<10:]).encode()),
		// split frame that completes normally
		"complete": mc(true, opText, text).encode(),
		// invalid UTF-8 at the end of a split text frame
		"utf8": mc(true, opText, bad).encode(),
		// read limit exceeded by a continuation of a lent message
		"limit": cat(mc(false, opBinary, big[:30<<10]).encode(), mc(true, opCont, big[:40<<10]).encode()),
		// protocol error: new data frame while a fragmented message is open
		"protocol": cat(mc(false, opBinary, big[:20<<10]).encode(), mc(true, opBinary, big[:10]).encode()),
		// Close while partial (stream truncated below)
		"partial": mc(true, opBinary, big[:50<<10]).encode(),
	}
	lender := &Lender{}
	cfgLimit := srv
	cfgLimit.ReadLimit = 64 << 10
	var parsers []*Parser
	for round := 0; round < 3; round++ {
		for name, stream := range cases {
			cfg := srv
			if name == "limit" {
				cfg = cfgLimit
			}
			cfg.Lender = lender
			p := NewParser(cfg)
			parsers = append(parsers, p)
			in := append([]byte(nil), stream...)
			if name == "partial" {
				in = in[:len(in)/2]
			}
			sink := &scribbleSink{}
			var err error
			for off := 0; off < len(in) && err == nil; off += 7 << 10 {
				_, err = p.Parse(append([]byte(nil), in[off:min(off+7<<10, len(in))]...), sink)
				auditLender(t, lender, parsers)
			}
			switch name {
			case "regrow-mid", "complete":
				if err != nil || len(sink.events) != 1 {
					t.Fatalf("%s: err=%v events=%d", name, err, len(sink.events))
				}
			case "partial":
				if err != nil || !p.lent {
					t.Fatalf("%s: err=%v lent=%v", name, err, p.lent)
				}
			default:
				if err == nil {
					t.Fatalf("%s: expected an error", name)
				}
				if p.lent {
					t.Fatalf("%s: fatal error kept a lent buffer", name)
				}
			}
		}
		// close a third of the parsers each round, the rest at the end
		for len(parsers) > 2*len(cases)/3 {
			parsers[0].Close()
			parsers = parsers[1:]
			auditLender(t, lender, parsers)
		}
	}
	for _, p := range parsers {
		p.Close()
		p.Close()
	}
	checkLenderEmpty(t, lender, parsers)
}

func lenderRound(t testing.TB, parsers []*Parser, first, second []byte, sink Sink) {
	for _, p := range parsers {
		if _, err := p.Parse(first, sink); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range parsers {
		if _, err := p.Parse(second, sink); err != nil {
			t.Fatal(err)
		}
	}
}

// Many parsers on one lender each hold a split frame at once. Steady state must
// not allocate, as private per-parser buffers do not
func TestLenderHighConcurrencySteadyState(t *testing.T) {
	for _, size := range []int{1000, 16 << 10, 33 << 10, 64 << 10} {
		for _, n := range []int{8, 128, 512} {
			body := bytes.Repeat([]byte("x"), size)
			stream := (wireFrame{fin: true, opcode: opBinary, payload: body, masked: true}).encode()
			half := len(stream) / 2
			first := append([]byte(nil), stream[:half]...)
			second := append([]byte(nil), stream[half:]...)
			lender := &Lender{}
			ps := make([]*Parser, n)
			for i := range ps {
				cfg := srv
				cfg.Lender = lender
				ps[i] = NewParser(cfg)
			}
			sink := &nopSink{}
			lenderRound(t, ps, first, second, sink)
			allocs := testing.AllocsPerRun(10, func() { lenderRound(t, ps, first, second, sink) })
			if allocs != 0 {
				t.Errorf("size=%d conns=%d: %.0f allocs per round", size, n, allocs)
			}
			// the lender holds at most the power-of-two rounding of the private
			// buffers it replaces
			if bound := n * max(nextPow2(size), 512); lender.freeBytes+lender.lentBytes > bound {
				t.Errorf("size=%d conns=%d: holds %d > %d", size, n, lender.freeBytes+lender.lentBytes, bound)
			}
			for _, p := range ps {
				p.Close()
			}
			if lender.freeBytes != 0 || lender.quota != 0 {
				t.Errorf("size=%d conns=%d: retained %d after close", size, n, lender.freeBytes)
			}
		}
	}
}

type nopSink struct{ n int }

func (s *nopSink) Message(MessageType, []byte) error { s.n++; return nil }
func (s *nopSink) Control(Opcode, []byte) error      { return nil }

func TestLenderHonorsReadLimit(t *testing.T) {
	lender := &Lender{}
	cfg := srv
	cfg.ReadLimit = 1000
	cfg.Lender = lender
	p := NewParser(cfg)
	defer p.Close()
	stream := (wireFrame{fin: true, opcode: opBinary, payload: bytes.Repeat([]byte("y"), 1000), masked: true}).encode()
	if _, err := p.Parse(append([]byte(nil), stream[:10]...), &nopSink{}); err != nil {
		t.Fatal(err)
	}
	if !p.lent || cap(p.msgBuf) != 1000 {
		t.Fatalf("partial frame buffer cap %d, want 1000", cap(p.msgBuf))
	}
}

func TestLenderIdleTrim(t *testing.T) {
	lender := &Lender{}
	cfg := srv
	cfg.Lender = lender
	ps := make([]*Parser, 16)
	stream := (wireFrame{fin: true, opcode: opBinary, payload: bytes.Repeat([]byte("z"), 64<<10), masked: true}).encode()
	for i := range ps {
		ps[i] = NewParser(cfg)
	}
	lenderRound(t, ps, stream[:100], stream[100:], &nopSink{})
	if lender.freeBytes != 16*64<<10 {
		t.Fatalf("retained %d after round", lender.freeBytes)
	}
	for range lendIdleTicks - 1 {
		lender.Idle()
	}
	if lender.freeBytes != 16*64<<10 {
		t.Fatal("trimmed before the idle threshold")
	}
	lender.Idle()
	if lender.freeBytes != 8*64<<10 {
		t.Fatalf("first trim kept %d", lender.freeBytes)
	}
	for range 8 {
		lender.Idle()
	}
	if lender.freeBytes != 0 {
		t.Fatalf("idle trims kept %d", lender.freeBytes)
	}
	// an active poll resets the idle count and the next round allocates again
	lenderRound(t, ps, stream[:100], stream[100:], &nopSink{})
	lender.Active()
	lender.Idle()
	if lender.freeBytes != 16*64<<10 || lender.idle != 1 {
		t.Fatalf("after activity: retained %d idle %d", lender.freeBytes, lender.idle)
	}
	for _, p := range ps {
		p.Close()
	}
	if lender.freeBytes != 0 {
		t.Fatal("close kept free buffers")
	}
}

// panicSink panics on every message after running check, if set
type panicSink struct{ check func(data []byte) }

func (s panicSink) Message(_ MessageType, data []byte) error {
	if s.check != nil {
		s.check(data)
	}
	panic("handler")
}
func (panicSink) Control(Opcode, []byte) error { return nil }

func TestLenderHandlerPanic(t *testing.T) {
	lender := &Lender{}
	cfg := srv
	cfg.Lender = lender
	stream := mc(true, opBinary, bytes.Repeat([]byte("p"), 32<<10)).encode()
	var ps []*Parser
	sink := panicSink{check: func(data []byte) { auditLender(t, lender, ps, data) }}
	for range 8 {
		p := NewParser(cfg)
		ps = append(ps, p)
		if _, err := p.Parse(append([]byte(nil), stream[:100]...), sink); err != nil {
			t.Fatal(err)
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("sink did not panic")
				}
			}()
			_, _ = p.Parse(append([]byte(nil), stream[100:]...), sink)
		}()
		auditLender(t, lender, ps)
		if lender.lentBytes != 0 {
			t.Fatalf("panic left lent=%d", lender.lentBytes)
		}
	}
	for _, p := range ps {
		p.Close()
	}
	checkLenderEmpty(t, lender, ps)
}

// splitRound feeds each parser its message in two halves, all first halves
// before any second half, so every message is partial at once
func splitRound(t testing.TB, ps []*Parser, msgs [][]byte, sink Sink) {
	for i, p := range ps {
		m := msgs[i%len(msgs)]
		if _, err := p.Parse(m[:len(m)/2], sink); err != nil {
			t.Fatal(err)
		}
	}
	for i, p := range ps {
		m := msgs[i%len(msgs)]
		if _, err := p.Parse(m[len(m)/2:], sink); err != nil {
			t.Fatal(err)
		}
	}
}

// Mixed split sizes must not allocate more in steady state than private
// per-parser buffers do
func TestLenderMixedSizesNoWorseThanPrivate(t *testing.T) {
	enc := func(n int) []byte {
		return (wireFrame{fin: true, opcode: opBinary, payload: bytes.Repeat([]byte("m"), n), masked: true}).encode()
	}
	r := rand.New(rand.NewPCG(5, 9))
	random := func(conns, rounds int) [][][]byte {
		out := make([][][]byte, rounds)
		for i := range out {
			for range conns {
				out[i] = append(out[i], enc(512+r.IntN(64<<10-512+1)))
			}
		}
		return out
	}
	cases := []struct {
		name   string
		conns  int
		rounds [][][]byte
	}{
		{"alternate-1", 1, [][][]byte{{enc(64 << 10)}, {enc(1000)}}},
		{"alternate-64", 64, [][][]byte{{enc(64 << 10), enc(1000)}, {enc(1000), enc(64 << 10)}}},
		{"random-256", 256, random(256, 4)},
	}
	for _, c := range cases {
		allocs := map[bool]float64{}
		for _, useLender := range []bool{false, true} {
			lender := &Lender{}
			ps := make([]*Parser, c.conns)
			for i := range ps {
				cfg := srv
				if useLender {
					cfg.Lender = lender
				}
				ps[i] = NewParser(cfg)
			}
			run := func() {
				for _, msgs := range c.rounds {
					splitRound(t, ps, msgs, &nopSink{})
				}
			}
			run()
			run()
			allocs[useLender] = testing.AllocsPerRun(5, run)
			for _, p := range ps {
				p.Close()
			}
		}
		if allocs[true] > allocs[false] {
			t.Errorf("%s: lender %.1f allocs per pass, private %.1f", c.name, allocs[true], allocs[false])
		}
		t.Logf("%s: lender %.1f private %.1f allocs per pass", c.name, allocs[true], allocs[false])
	}
}

// A miss while free buffers of smaller classes are held must not let free plus
// lent capacity exceed the quota
func TestLenderMissKeepsBound(t *testing.T) {
	lender := &Lender{}
	ps := make([]*Parser, 64)
	for i := range ps {
		cfg := srv
		cfg.Lender = lender
		ps[i] = NewParser(cfg)
	}
	small := (wireFrame{fin: true, opcode: opBinary, payload: bytes.Repeat([]byte("s"), 32<<10), masked: true}).encode()
	large := (wireFrame{fin: true, opcode: opBinary, payload: bytes.Repeat([]byte("l"), 64<<10), masked: true}).encode()
	for _, stream := range [][]byte{small, large, small, large} {
		for _, p := range ps {
			if _, err := p.Parse(append([]byte(nil), stream[:100]...), &nopSink{}); err != nil {
				t.Fatal(err)
			}
			auditLender(t, lender, ps)
		}
		for _, p := range ps {
			if _, err := p.Parse(append([]byte(nil), stream[100:]...), &nopSink{}); err != nil {
				t.Fatal(err)
			}
			auditLender(t, lender, ps)
		}
	}
	for _, p := range ps {
		p.Close()
	}
	checkLenderEmpty(t, lender, ps)
}

// lenderOp is one generated message, possibly invalid, as wire bytes
func lenderOp(r *rand.Rand) []byte {
	size := []int{0, 7, 500, 1000, 1025, 5000, 32 << 10, 32<<10 + 1, 33000, 40000, 64<<10 - 1, 64 << 10, 64<<10 + 1, 100 << 10}[r.IntN(14)]
	body := make([]byte, size)
	for i := range body {
		body[i] = byte('a' + r.IntN(26))
	}
	op := byte(opBinary)
	if r.IntN(2) == 0 {
		op = opText
		if size > 0 && r.IntN(40) == 0 {
			body[size-1] = 0xff
		}
	}
	if r.IntN(60) == 0 {
		// a data frame inside an open fragmented message
		return cat(mc(false, op, body).encode(), mc(true, opBinary, []byte("x")).encode())
	}
	if size < 2 || r.IntN(2) == 0 {
		return mc(true, op, body).encode()
	}
	var out []byte
	for off, f := 0, 0; off < size; f++ {
		end := min(size, off+1+r.IntN(size-off))
		o := op
		if f > 0 {
			o = opCont
		}
		out = append(out, mc(end == size, o, body[off:end]).encode()...)
		if end < size && r.IntN(3) == 0 {
			out = append(out, mc(true, opPing, []byte("p")).encode()...)
		}
		off = end
	}
	return out
}

// lenderConn pairs a parser on the shared lender with a private twin fed the
// same chunks, so both must deliver the same events and fail at the same point
type lenderConn struct {
	p, twin       *Parser
	sink, twinRec *recSink
	stream        []byte
	off           int
	err, twinErr  error
	panicAt       int // message count at which both sinks panic, 0 for never
}

type panicAtSink struct {
	*recSink
	at    int
	n     int
	check func([]byte)
}

func (s *panicAtSink) Message(typ MessageType, data []byte) error {
	if s.check != nil {
		s.check(data)
	}
	s.n++
	if s.n == s.at {
		panic("handler")
	}
	return s.recSink.Message(typ, data)
}

func parseRecover(p *Parser, in []byte, s Sink) (panicked bool, err error) {
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()
	_, err = p.Parse(in, s)
	return false, err
}

// Many parsers share one lender while messages of mixed sizes, fragments,
// pings, read limits, protocol and UTF-8 errors, handler panics, mid-message
// closes and idle polls interleave. Ownership and accounting are audited after
// every step and inside every delivery, and output must match private parsers.
func TestLenderRandomOwnership(t *testing.T) {
	limits := []int64{0, 1000, 33000, 70000, 16 << 20}
	seeds, steps := uint64(16), 2000
	if raceEnabled {
		seeds, steps = 2, 1000
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		r := rand.New(rand.NewPCG(seed, 11))
		lender := &Lender{}
		// all holds the live parser of each slot. Closed parsers hold nothing,
		// so the audit counters must match the live ones alone.
		all := make([]*Parser, 32)
		newConn := func(slot int) *lenderConn {
			cfg := srv
			cfg.ReadLimit = limits[r.IntN(len(limits))]
			twinCfg := cfg
			cfg.Lender = lender
			c := &lenderConn{p: NewParser(cfg), twin: NewParser(twinCfg), sink: &recSink{}, twinRec: &recSink{}}
			for range 1 + r.IntN(6) {
				c.stream = append(c.stream, lenderOp(r)...)
			}
			if r.IntN(8) == 0 {
				c.panicAt = 1 + r.IntN(3)
			}
			all[slot] = c.p
			return c
		}
		conns := make([]*lenderConn, len(all))
		for i := range conns {
			conns[i] = newConn(i)
		}
		finish := func(i int) {
			c := conns[i]
			if !eventsEqual(c.sink.events, c.twinRec.events) || (c.err == nil) != (c.twinErr == nil) {
				t.Fatalf("seed %d conn %d: lender %d events err %v, private %d events err %v",
					seed, i, len(c.sink.events), c.err, len(c.twinRec.events), c.twinErr)
			}
			c.p.Close()
			c.twin.Close()
			auditLender(t, lender, all)
			conns[i] = newConn(i)
		}
		for step := 0; step < steps; step++ {
			switch r.IntN(40) {
			case 0:
				lender.Idle()
				auditLender(t, lender, all)
				continue
			case 1:
				lender.Active()
				continue
			case 2:
				// teardown mid-stream
				finish(r.IntN(len(conns)))
				continue
			}
			i := r.IntN(len(conns))
			c := conns[i]
			if c.err != nil || c.off >= len(c.stream) {
				finish(i)
				continue
			}
			end := min(len(c.stream), c.off+1+r.IntN(48<<10))
			chunk := c.stream[c.off:end]
			c.off = end
			s := &panicAtSink{recSink: c.sink, at: c.panicAt, check: func(data []byte) { auditLender(t, lender, all, data) }}
			ts := &panicAtSink{recSink: c.twinRec, at: c.panicAt}
			panicked, err := parseRecover(c.p, append([]byte(nil), chunk...), s)
			twinPanicked, twinErr := parseRecover(c.twin, append([]byte(nil), chunk...), ts)
			c.panicAt -= s.n
			if c.panicAt < 0 {
				c.panicAt = 0
			}
			auditLender(t, lender, all)
			if panicked != twinPanicked {
				t.Fatalf("seed %d conn %d: panic %v, private %v", seed, i, panicked, twinPanicked)
			}
			c.err, c.twinErr = err, twinErr
			if panicked {
				// the Engine tears the connection down after a handler panic
				c.err, c.twinErr = errSinkBoom, errSinkBoom
				finish(i)
			}
		}
		for i := range conns {
			conns[i].p.Close()
			conns[i].twin.Close()
		}
		checkLenderEmpty(t, lender, all)
	}
}

// A message that outgrows the heap tier moves to the mid pool and its parser
// no longer charges heap retention to the quota
func TestLenderMidPromotionDropsQuota(t *testing.T) {
	lender := &Lender{}
	cfg := srv
	cfg.Lender = lender
	p := NewParser(cfg)
	ps := []*Parser{p}
	body := bytes.Repeat([]byte("m"), 100<<10)
	first := mc(false, opBinary, body[:20<<10]).encode()
	if _, err := p.Parse(first, &nopSink{}); err != nil {
		t.Fatal(err)
	}
	if !p.lent || lender.quota == 0 {
		t.Fatalf("heap fragment not lent: lent=%v quota=%d", p.lent, lender.quota)
	}
	// park past 64 KiB so the message has moved to the mid pool
	rest := mc(true, opCont, body[20<<10:]).encode()
	park := len(rest) * 3 / 4
	if _, err := p.Parse(rest[:park], &nopSink{}); err != nil {
		t.Fatal(err)
	}
	auditLender(t, lender, ps)
	if p.lent || p.midRef == nil || lender.quota != 0 || lender.lentBytes != 0 {
		t.Fatalf("after mid promotion: lent=%v mid=%v quota=%d lentBytes=%d", p.lent, p.midRef != nil, lender.quota, lender.lentBytes)
	}
	sink := &recSink{}
	if _, err := p.Parse(rest[park:], sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 1 || !bytes.Equal(sink.events[0].data, body) || lender.quota != 0 {
		t.Fatalf("delivery: events=%d quota=%d", len(sink.events), lender.quota)
	}
	p.Close()
	checkLenderEmpty(t, lender, ps)
}

// A small partial message must not hold a larger free buffer funded by other
// parsers' quota
func TestLenderBorrowWithinOwnQuota(t *testing.T) {
	lender := &Lender{}
	newPs := func(n int) []*Parser {
		ps := make([]*Parser, n)
		for i := range ps {
			cfg := srv
			cfg.Lender = lender
			ps[i] = NewParser(cfg)
		}
		return ps
	}
	big, small := newPs(16), newPs(16)
	all := append(append([]*Parser(nil), big...), small...)
	bigMsg := mc(true, opBinary, bytes.Repeat([]byte("b"), 64<<10)).encode()
	smallMsg := mc(true, opBinary, bytes.Repeat([]byte("s"), 600)).encode()
	lenderRound(t, big, bigMsg[:100], bigMsg[100:], &nopSink{})
	for _, p := range small {
		if _, err := p.Parse(append([]byte(nil), smallMsg[:50]...), &nopSink{}); err != nil {
			t.Fatal(err)
		}
		if cap(p.msgBuf) > 1024 {
			t.Fatalf("600 B partial holds %d B", cap(p.msgBuf))
		}
	}
	for _, p := range big {
		if _, err := p.Parse(append([]byte(nil), bigMsg[:100]...), &nopSink{}); err != nil {
			t.Fatal(err)
		}
	}
	auditLender(t, lender, all)
	for _, p := range all {
		p.Close()
	}
	checkLenderEmpty(t, lender, all)
}
