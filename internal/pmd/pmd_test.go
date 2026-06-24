package pmd

import (
	"bytes"
	"compress/flate"
	"io"
	"math/rand"
	"runtime"
	"testing"
)

// --- helpers -----------------------------------------------------------------

// rawInflate inflates a complete DEFLATE stream (with the sync-flush tail
// present) independently of the codec, to cross-check tail handling.
func rawInflate(t *testing.T, b []byte) ([]byte, error) {
	t.Helper()
	r := flate.NewReader(bytes.NewReader(b))
	defer r.Close()
	return io.ReadAll(r)
}

func incompressible(n int) []byte {
	rng := rand.New(rand.NewSource(0xC0DE))
	b := make([]byte, n)
	rng.Read(b)
	return b
}

// roundTrip compresses then decompresses payload through the pooled helpers and
// returns the recovered bytes.
func roundTrip(t *testing.T, payload []byte, maxSize int) []byte {
	t.Helper()
	comp, err := Compress(nil, payload, flate.DefaultCompression)
	if err != nil {
		t.Fatalf("Compress: %v", err)
	}
	got, err := Decompress(nil, comp, maxSize)
	if err != nil {
		t.Fatalf("Decompress: %v", err)
	}
	return got
}

// --- Criterion 1: round-trips recover byte-identical payloads -----------------

func TestRoundTripPayloads(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{"empty", []byte{}},
		{"one_byte", []byte{0x41}},
		{"repetitive", bytes.Repeat([]byte("permessage-deflate "), 4096)},
		{"incompressible_random", incompressible(64 * 1024)},
		{"multi_flate_window_64KB", incompressible(64 * 1024)}, // > 32KB window
		{"multi_window_repetitive_100KB", bytes.Repeat([]byte("abcdefgh"), 100*1024/8)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := roundTrip(t, tc.payload, 1<<20+len(tc.payload))
			if !bytes.Equal(got, tc.payload) {
				t.Fatalf("round-trip mismatch: got %d bytes, want %d bytes (equal=%v)",
					len(got), len(tc.payload), bytes.Equal(got, tc.payload))
			}
		})
	}
}

func TestRoundTripEmptyIsSingleZeroByte(t *testing.T) {
	// RFC 7692 §7.2.3.6: an empty message compresses to the single octet 0x00.
	comp, err := Compress(nil, nil, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(comp, []byte{0x00}) {
		t.Fatalf("empty message compressed to % x, want 00", comp)
	}
	got, err := Decompress(nil, comp, 1024)
	if err != nil {
		t.Fatalf("Decompress: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("decompressed empty to %d bytes, want 0", len(got))
	}
}

func TestDecompressAppendsToDst(t *testing.T) {
	// Output is appended to the caller's dst (caller-buffer contract).
	prefix := []byte("KEEP-ME")
	comp, _ := Compress(nil, []byte("hello world"), flate.DefaultCompression)
	got, err := Decompress(append([]byte{}, prefix...), comp, 1024)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte{}, prefix...), []byte("hello world")...)
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// --- Criterion 2: RFC 7692 §7.2.1 tail strip/append --------------------------

func TestCompressStripsSyncFlushTail(t *testing.T) {
	payload := []byte("the tail must be stripped from the compressed body")
	comp, err := Compress(nil, payload, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.HasSuffix(comp, deflateTail[:]) {
		t.Fatalf("compressed body still ends with the 00 00 FF FF sync-flush tail: % x", comp)
	}
	// Re-appending the tail must yield a complete, independently-inflatable
	// DEFLATE stream that recovers the payload (the append is what the receiver
	// does, proving the strip removed exactly the flush marker).
	withTail := append(append([]byte{}, comp...), deflateTail[:]...)
	got, err := rawInflate(t, withTail)
	// A non-final sync flush followed by EOF yields ErrUnexpectedEOF after the
	// full payload is delivered; that is the expected terminal condition.
	if err != nil && err != io.ErrUnexpectedEOF {
		t.Fatalf("rawInflate(comp+tail): %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("rawInflate(comp+tail) = %q, want %q", got, payload)
	}
}

func TestStrippedBodyExactlyFourBytesShorter(t *testing.T) {
	// Cross-check against a hand-built sync flush from the SAME engine that backs
	// defaultPool: our stripped body must be exactly that Flush output minus the 4
	// trailing tail bytes. Driving the reference through defaultPool.f keeps the
	// invariant engine-agnostic (it holds for klauspost, stdlib, or any factory)
	// rather than pinning it to one flate implementation's exact bytes.
	payload := []byte("exactly four fewer bytes than a raw sync flush")
	var buf bytes.Buffer
	fw, err := defaultPool.f.NewFlateWriter(flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	fw.Reset(&buf)
	if _, err := fw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := fw.Flush(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	if !bytes.HasSuffix(raw, deflateTail[:]) {
		t.Fatalf("A3 violated: engine Flush output does not end with 00 00 FF FF: % x", raw)
	}
	comp, _ := Compress(nil, payload, flate.DefaultCompression)
	if !bytes.Equal(comp, raw[:len(raw)-4]) {
		t.Fatalf("Compress body != engine Flush minus tail\n got: % x\nwant: % x", comp, raw[:len(raw)-4])
	}
}

func TestDecompressRequiresTailAppend(t *testing.T) {
	// Prove the receiver-side append is load-bearing: inflating the stripped
	// body WITHOUT the tail does not cleanly deliver the message, but Decompress
	// (which appends the tail) does.
	payload := bytes.Repeat([]byte("xyz123"), 500)
	comp, _ := Compress(nil, payload, flate.DefaultCompression)

	// Without appending the tail: raw inflate of the bare stripped body must not
	// successfully return the full payload with a clean EOF.
	bare, errBare := rawInflate(t, comp)
	if errBare == nil && bytes.Equal(bare, payload) {
		t.Fatalf("bare stripped body inflated cleanly without the tail; tail append would be unnecessary")
	}

	// With Decompress (appends tail): full payload recovered.
	got, err := Decompress(nil, comp, len(payload)+16)
	if err != nil {
		t.Fatalf("Decompress: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("Decompress recovered %d bytes, want %d", len(got), len(payload))
	}
}

// --- Criterion 3: no context takeover (per-message dictionary reset) ----------

func TestNoContextTakeoverIndependentMessages(t *testing.T) {
	// If state leaked across messages, compressing B after A would differ from
	// compressing B standalone. Equality proves the dictionary is reset.
	a := bytes.Repeat([]byte("aaaaAAAA"), 1000)
	b := bytes.Repeat([]byte("bbbbBBBB"), 1000)

	w, err := NewWriter(flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	w.Compress(nil, a) // establish any state A would leave behind
	bAfterA := append([]byte{}, w.Compress(nil, b)...)

	wStandalone, _ := NewWriter(flate.DefaultCompression)
	bStandalone := wStandalone.Compress(nil, b)

	if !bytes.Equal(bAfterA, bStandalone) {
		t.Fatalf("message B compressed differently after A (%d bytes) vs standalone (%d bytes): context leaked",
			len(bAfterA), len(bStandalone))
	}
}

func TestNoContextTakeoverRepeatedMessageSameSize(t *testing.T) {
	// Compressing the same highly-repetitive message twice in a row must give
	// identical sizes; with context takeover the second would shrink markedly.
	msg := bytes.Repeat([]byte("the quick brown fox "), 2000)
	w, _ := NewWriter(flate.DefaultCompression)
	first := len(w.Compress(nil, msg))
	second := len(w.Compress(nil, msg))
	if first != second {
		t.Fatalf("no-context-takeover violated: first=%d second=%d (state carried over)", first, second)
	}
	// And both round-trip.
	c := w.Compress(nil, msg)
	got, err := Decompress(nil, c, len(msg)+16)
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("round-trip after reuse failed: err=%v equal=%v", err, bytes.Equal(got, msg))
	}
}

// --- Criterion 4: decompression-bomb safety ----------------------------------

func TestDecompressBombRejected(t *testing.T) {
	// A tiny compressed frame that inflates to 50 MiB must be rejected by a
	// small cap, with the output buffer never approaching the bomb size.
	const bombSize = 50 << 20
	bomb := make([]byte, bombSize) // 50 MiB of zeros, extremely compressible
	comp, err := Compress(nil, bomb, flate.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if len(comp) > 1<<20 {
		t.Fatalf("bomb did not compress small enough to be a meaningful test: %d bytes", len(comp))
	}
	t.Logf("bomb: %d bytes -> %d compressed (%.0fx)", bombSize, len(comp), float64(bombSize)/float64(len(comp)))

	const cap = 1 << 20 // 1 MiB cap
	dst := make([]byte, 0, 4096)
	got, err := Decompress(dst, comp, cap)
	if err != ErrTooLarge {
		t.Fatalf("Decompress(bomb) err = %v, want ErrTooLarge", err)
	}
	if len(got) != 0 {
		t.Fatalf("bomb output not truncated: %d bytes returned", len(got))
	}
}

func TestDecompressCapBoundary(t *testing.T) {
	// A message exactly at the cap passes; one byte over is rejected.
	payload := bytes.Repeat([]byte{0x5a}, 4096)
	comp, _ := Compress(nil, payload, flate.DefaultCompression)

	// Exactly at cap: ok.
	got, err := Decompress(nil, comp, len(payload))
	if err != nil {
		t.Fatalf("at-cap Decompress: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("at-cap round-trip mismatch")
	}

	// One under the payload size: rejected.
	if _, err := Decompress(nil, comp, len(payload)-1); err != ErrTooLarge {
		t.Fatalf("over-cap Decompress err = %v, want ErrTooLarge", err)
	}
}

func TestDecompressCapMemoryBounded(t *testing.T) {
	// Even with a generous-looking starting buffer, the working buffer capacity
	// must never exceed maxSize+1 past the start while a bomb inflates.
	const bombSize = 16 << 20
	bomb := make([]byte, bombSize)
	comp, _ := Compress(nil, bomb, flate.BestCompression)

	const cap = 64 << 10 // 64 KiB
	got, err := Decompress(nil, comp, cap)
	if err != ErrTooLarge {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if c := cap2(got); c > cap+1 {
		// got is truncated to len 0 on error, but its backing cap is observable.
		t.Fatalf("buffer cap %d exceeded maxSize+1 (%d) during bomb inflate", c, cap+1)
	}
}

func cap2(b []byte) int { return cap(b) }

func TestDecompressUnlimitedWhenCapNonPositive(t *testing.T) {
	payload := bytes.Repeat([]byte("data"), 100000) // 400 KB
	comp, _ := Compress(nil, payload, flate.DefaultCompression)
	got, err := Decompress(nil, comp, 0) // 0 == no cap
	if err != nil {
		t.Fatalf("uncapped Decompress: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("uncapped round-trip mismatch")
	}
}

func TestDecompressGarbageErrorsNoPanic(t *testing.T) {
	// Corrupt input must error cleanly (not panic, not hang).
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Decompress panicked on garbage: %v", r)
		}
	}()
	garbage := []byte{0xde, 0xad, 0xbe, 0xef, 0x12, 0x34}
	if _, err := Decompress(nil, garbage, 1<<20); err == nil {
		t.Fatalf("Decompress(garbage) returned nil error")
	}
}

// --- Criterion 5: pooled reuse + allocs strictly below gorilla ------------

// gorilla v1.5.3 baselines,
// deflate allocs/op at 125B / 1KB / 64KB. The codec must be strictly below
// these. These are full WriteMessage/ReadMessage paths; the pure codec is a
// subset, so the comparison is conservative.
var (
	gorillaWriteAllocs = map[int]float64{125: 3, 1024: 3, 64 * 1024: 5}
	gorillaReadAllocs  = map[int]float64{125: 6, 1024: 8, 64 * 1024: 21}
)

// TestCompressAllocsBelowGorilla measures the pooled steady-state codec cost
// with a caller-reused destination buffer (the usage the Conn layer will have):
// pool reuse amortizes flate's internal buffers and the output goes into a
// caller buffer with spare capacity. This is the conservative, sanctioned
// comparison (the pure codec is a strict subset of gorilla's full WriteMessage
// path). It is NOT a claim that flate is zero-alloc: the pool-miss cold path and
// the buffer-growth path both allocate.
func TestCompressAllocsBelowGorilla(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race; alloc gate runs without -race")
	}
	for _, size := range []int{125, 1024, 64 * 1024} {
		src := incompressible(size)
		dst := make([]byte, 0, size+128) // caller-reused buffer
		allocs := testing.AllocsPerRun(200, func() {
			out, err := Compress(dst[:0], src, flate.DefaultCompression)
			if err != nil {
				t.Fatal(err)
			}
			dst = out[:0:cap(out)]
		})
		limit := gorillaWriteAllocs[size]
		t.Logf("Compress %dB: %.2f allocs/op (gorilla %v)", size, allocs, limit)
		if allocs >= limit {
			t.Fatalf("Compress %dB: %.2f allocs/op, must be strictly < gorilla %v", size, allocs, limit)
		}
	}
}

func TestDecompressAllocsBelowGorilla(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race; alloc gate runs without -race")
	}
	for _, size := range []int{125, 1024, 64 * 1024} {
		src := incompressible(size)
		comp, err := Compress(nil, src, flate.DefaultCompression)
		if err != nil {
			t.Fatal(err)
		}
		dst := make([]byte, 0, size+128)
		allocs := testing.AllocsPerRun(200, func() {
			out, err := Decompress(dst[:0], comp, size+1024)
			if err != nil {
				t.Fatal(err)
			}
			dst = out[:0:cap(out)]
		})
		limit := gorillaReadAllocs[size]
		t.Logf("Decompress %dB: %.2f allocs/op (gorilla %v)", size, allocs, limit)
		if allocs >= limit {
			t.Fatalf("Decompress %dB: %.2f allocs/op, must be strictly < gorilla %v", size, allocs, limit)
		}
	}
}

func TestPoolReuseManyMessages(t *testing.T) {
	// Hammer the pool to confirm Reset-reuse stays correct across many messages
	// and levels.
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		n := rng.Intn(4096)
		payload := make([]byte, n)
		rng.Read(payload)
		level := flate.HuffmanOnly + rng.Intn(maxLevel-flate.HuffmanOnly+1)
		comp, err := Compress(nil, payload, level)
		if err != nil {
			t.Fatalf("Compress(level=%d): %v", level, err)
		}
		got, err := Decompress(nil, comp, n+1024)
		if err != nil {
			t.Fatalf("Decompress: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("iter %d: round-trip mismatch at n=%d level=%d", i, n, level)
		}
	}
}

func TestConcurrentPoolUse(t *testing.T) {
	// The package-level pooled helpers hand each call its own Writer/Reader, so
	// they must be safe for concurrent use (the Conn layer relies on this).
	// Run under -race to catch shared-state corruption.
	const goroutines = 16
	done := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		go func(seed int64) {
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 200; i++ {
				n := rng.Intn(2048)
				payload := make([]byte, n)
				rng.Read(payload)
				comp, err := Compress(nil, payload, flate.DefaultCompression)
				if err != nil {
					done <- err
					return
				}
				got, err := Decompress(nil, comp, n+1024)
				if err != nil {
					done <- err
					return
				}
				if !bytes.Equal(got, payload) {
					done <- io.ErrUnexpectedEOF // sentinel: mismatch
					return
				}
			}
			done <- nil
		}(int64(g))
	}
	for g := 0; g < goroutines; g++ {
		if err := <-done; err != nil {
			t.Fatalf("concurrent round-trip failed: %v", err)
		}
	}
}

// TestCodecPoolSurvivesGC is the distinguishing property of the GC-surviving
// codec free-list versus the sync.Pool it replaces: a codec returned to the
// pool is still cached for reuse after a GC. A sync.Pool would have evicted it,
// forcing a full codec rebuild on the next message (the ~5 allocs/op
// residual under the GC-heavy large-deflate echo workload).
func TestCodecPoolSurvivesGC(t *testing.T) {
	var wp codecPool[*Writer]
	w, err := newWriter(stdlibFactory{}, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	wp.put(w)
	runtime.GC()
	runtime.GC()
	got, ok := wp.get()
	if !ok || got != w {
		t.Fatalf("codec pool did not survive GC: ok=%v sameWriter=%v", ok, got == w)
	}

	var rp codecPool[*Reader]
	r := newReader(stdlibFactory{})
	rp.put(r)
	runtime.GC()
	if got, ok := rp.get(); !ok || got != r {
		t.Fatalf("reader pool did not survive GC: ok=%v sameReader=%v", ok, got == r)
	}
}

// TestCodecPoolCapAndMiss verifies the fixed, N-independent retention bound: an
// empty pool misses (cold build), and Put past codecShards×codecSlotsPerCell
// drops the excess so a drain returns exactly the cap.
func TestCodecPoolCapAndMiss(t *testing.T) {
	var p codecPool[*Reader]
	if _, ok := p.get(); ok {
		t.Fatal("get on empty pool returned ok=true")
	}
	total := codecShards * codecSlotsPerCell
	for i := 0; i < total+10; i++ {
		p.put(newReader(stdlibFactory{}))
	}
	got := 0
	for {
		if _, ok := p.get(); ok {
			got++
		} else {
			break
		}
	}
	if got != total {
		t.Fatalf("pool retained %d codecs, want exactly %d (cap = codecShards×codecSlotsPerCell)", got, total)
	}
}

func TestInvalidLevelRejected(t *testing.T) {
	if _, err := Compress(nil, []byte("x"), 99); err == nil {
		t.Fatal("Compress with invalid level returned nil error")
	}
	if _, err := NewWriter(-99); err == nil {
		t.Fatal("NewWriter with invalid level returned nil error")
	}
}

// --- Pluggable-engine seam (PoolFor with a non-default factory) ---------------

// fakeFactory is a tiny in-test FlateFactory that delegates to stdlib
// compress/flate. It stands in for an out-of-tree engine (e.g. the klauspost
// submodule) so the seam — PoolFor(factory) routing through a SUPPLIED engine
// rather than the default stdlib defaultPool — is exercised without taking a
// third-party dependency in the dependency-free root module. It is a distinct,
// comparable zero-size type, so PoolFor maps it to its own shared pool.
type fakeFactory struct{}

func (fakeFactory) NewFlateWriter(level int) (FlateWriter, error) {
	return flate.NewWriter(io.Discard, level)
}

func (fakeFactory) NewFlateReader() FlateReader {
	return flate.NewReader(nil).(FlateReader)
}

func TestPoolForSuppliedFactory(t *testing.T) {
	p := PoolFor(fakeFactory{})
	if p == nil {
		t.Fatal("PoolFor(fakeFactory{}) returned nil")
	}
	// A supplied factory must NOT collapse onto the default stdlib pool: a non-nil
	// comparable factory gets its own shared pool (Decision 3).
	if p == PoolFor(nil) {
		t.Fatal("supplied factory shares the default pool; PoolFor must give it its own")
	}
	// The same factory value always yields the same pool, process-wide.
	if p != PoolFor(fakeFactory{}) {
		t.Fatal("PoolFor(fakeFactory{}) returned different pools for equal factory values")
	}
	// And it round-trips: the seam carries compression behavior end to end.
	payload := bytes.Repeat([]byte("pluggable engine seam "), 256)
	comp, err := p.Compress(nil, payload, flate.DefaultCompression)
	if err != nil {
		t.Fatalf("Compress via supplied factory: %v", err)
	}
	got, err := p.Decompress(nil, comp, len(payload)+1024)
	if err != nil {
		t.Fatalf("Decompress via supplied factory: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("supplied-factory round-trip mismatch: %d vs %d bytes", len(got), len(payload))
	}
}

// --- Assumption probes (A1, A3) ----------------------------------------------

// TestFlateResetterSupportsDictionary validates assumption A1: the stdlib flate
// reader implements flate.Resetter and Reset accepts a preset dictionary;
// context takeover depends on this.
func TestFlateResetterSupportsDictionary(t *testing.T) {
	dict := []byte("the quick brown fox jumps over the lazy dog ")
	msg := []byte("the quick brown fox is quick and brown")

	var buf bytes.Buffer
	dw, err := flate.NewWriterDict(&buf, flate.DefaultCompression, dict)
	if err != nil {
		t.Fatalf("flate.NewWriterDict: %v", err)
	}
	if _, err := dw.Write(msg); err != nil {
		t.Fatal(err)
	}
	if err := dw.Close(); err != nil {
		t.Fatal(err)
	}

	rc := flate.NewReader(nil)
	rs, ok := rc.(flate.Resetter)
	if !ok {
		t.Fatal("A1 CONTRADICTED: flate.NewReader does not return a flate.Resetter")
	}
	if err := rs.Reset(bytes.NewReader(buf.Bytes()), dict); err != nil {
		t.Fatalf("A1 CONTRADICTED: Resetter.Reset(r, dict) failed: %v", err)
	}
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("A1 CONTRADICTED: read with dict failed: %v", err)
	}
	if !bytes.Equal(got, msg) {
		t.Fatalf("A1 CONTRADICTED: dict round-trip mismatch")
	}
}

// TestFlushProducesSyncFlushTail validates assumption A3: flate.Writer.Flush
// emits the 00 00 FF FF empty-stored-block marker.
func TestFlushProducesSyncFlushTail(t *testing.T) {
	var buf bytes.Buffer
	fw, _ := flate.NewWriter(&buf, flate.DefaultCompression)
	if _, err := fw.Write([]byte("validate the sync flush marker")); err != nil {
		t.Fatal(err)
	}
	if err := fw.Flush(); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasSuffix(buf.Bytes(), deflateTail[:]) {
		t.Fatalf("A3 CONTRADICTED: Flush output does not end with 00 00 FF FF: % x", buf.Bytes())
	}
}

// --- Fuzz: round-trip and decompress robustness ------------------------------

func FuzzRoundTrip(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("hello"))
	f.Add(bytes.Repeat([]byte("ab"), 1000))
	f.Fuzz(func(t *testing.T, payload []byte) {
		comp, err := Compress(nil, payload, flate.DefaultCompression)
		if err != nil {
			t.Fatalf("Compress: %v", err)
		}
		got, err := Decompress(nil, comp, len(payload)+1024)
		if err != nil {
			t.Fatalf("Decompress: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("round-trip mismatch: %d vs %d bytes", len(got), len(payload))
		}
	})
}

func FuzzDecompressNoPanicWithinCap(f *testing.F) {
	f.Add([]byte{0x00})
	f.Add([]byte{0xde, 0xad})
	f.Fuzz(func(t *testing.T, src []byte) {
		// Must never panic and must respect the cap regardless of input.
		const cap = 1 << 16
		got, err := Decompress(nil, src, cap)
		if err == nil && len(got) > cap {
			t.Fatalf("output %d exceeded cap %d with nil error", len(got), cap)
		}
	})
}
