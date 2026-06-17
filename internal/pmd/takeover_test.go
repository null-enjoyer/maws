package pmd

import (
	"bytes"
	"compress/flate"
	"io"
	"math/rand"
	"testing"
)

// --- helpers -----------------------------------------------------------------

// compressSeqTakeover compresses msgs in order through one retained
// TakeoverWriter and returns the per-message bodies (sync-flush tails stripped).
func compressSeqTakeover(t *testing.T, level int, msgs ...[]byte) [][]byte {
	t.Helper()
	w, err := NewTakeoverWriter(level)
	if err != nil {
		t.Fatalf("NewTakeoverWriter: %v", err)
	}
	bodies := make([][]byte, len(msgs))
	for i, m := range msgs {
		bodies[i] = append([]byte(nil), w.Compress(nil, m)...)
	}
	return bodies
}

// inflateContinuous decodes the per-message takeover bodies as ONE continuous
// DEFLATE stream — the view a streaming peer inflater (a single flate.Reader,
// never reset, window preserved) sees. It re-appends each message's stripped
// sync-flush tail and concatenates, then inflates the whole thing with a single
// stdlib flate.Reader. This is an INDEPENDENT conformance cross-check of the
// takeover wire: it uses neither TakeoverReader nor preset-dictionary resets.
func inflateContinuous(t *testing.T, bodies [][]byte) []byte {
	t.Helper()
	var stream []byte
	for _, b := range bodies {
		stream = append(stream, b...)
		stream = append(stream, deflateTail[:]...)
	}
	r := flate.NewReader(bytes.NewReader(stream))
	defer r.Close()
	got, err := io.ReadAll(r)
	// A trailing non-final sync flush makes ReadAll end in ErrUnexpectedEOF
	// after delivering the full payload; that is the expected terminal state.
	if err != nil && err != io.ErrUnexpectedEOF {
		t.Fatalf("inflateContinuous: %v", err)
	}
	return got
}

// --- Criterion 1: context takeover compresses cross-message (RATIO proof) -----

// TestTakeoverCompressionRatio is the load-bearing criterion-1 proof: with
// context takeover, a repeated/similar message compresses dramatically smaller
// than the SAME message under no-context-takeover, because later messages
// back-reference the retained dictionary. The ratio assertion proves the
// cross-message state is actually used (not merely retained).
func TestTakeoverCompressionRatio(t *testing.T) {
	// High-entropy content that barely compresses standalone, but is REPEATED
	// across messages — exactly the workload context takeover wins on. (A
	// self-similar message would compress well even standalone, hiding the
	// cross-message gain.)
	msg := incompressible(2048)

	// The same message standalone under no-context-takeover (the S3.3 per-message
	// reset codec) — the baseline every message pays without takeover. Random
	// data does not compress, so this stays ~2 KiB.
	noTakeover, err := Compress(nil, msg, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if len(noTakeover) < len(msg)*9/10 {
		t.Fatalf("baseline message compressed standalone to %d/%d — not high-entropy enough to prove takeover",
			len(noTakeover), len(msg))
	}

	// A sequence of the identical message through one retained TakeoverWriter.
	const n = 6
	seq := make([][]byte, n)
	for i := range seq {
		seq[i] = msg
	}
	bodies := compressSeqTakeover(t, flate.DefaultCompression, seq...)

	// Message 0 (cold dictionary) is ~the no-takeover size (no prior window).
	if len(bodies[0]) < len(noTakeover)/2 {
		t.Fatalf("first message already tiny (%d vs no-takeover %d) — test not exercising takeover",
			len(bodies[0]), len(noTakeover))
	}
	// Later messages must be DRAMATICALLY smaller — message N is now almost
	// entirely a back-reference to message 0 in the retained window.
	last := bodies[n-1]
	t.Logf("ratio: no-takeover=%d, takeover msg0=%d, takeover msg%d=%d (%.1fx smaller than no-takeover)",
		len(noTakeover), len(bodies[0]), n-1, len(last), float64(len(noTakeover))/float64(len(last)))
	if len(last) >= len(noTakeover)/10 {
		t.Fatalf("takeover message %d compressed to %d bytes, want << no-takeover %d (cross-message state not used)",
			n-1, len(last), len(noTakeover))
	}
}

// TestTakeoverWriterRetainsAcrossMessages (write-side A1): the second identical
// message must be smaller than the first through one retained writer — direct
// evidence the compressor's dictionary persists (it is NOT reset per message).
func TestTakeoverWriterRetainsAcrossMessages(t *testing.T) {
	msg := bytes.Repeat([]byte("retain this window "), 200)
	bodies := compressSeqTakeover(t, flate.DefaultCompression, msg, msg)
	if len(bodies[1]) >= len(bodies[0]) {
		t.Fatalf("second message (%d) not smaller than first (%d): dictionary was reset (no takeover)",
			len(bodies[1]), len(bodies[0]))
	}
	// And a no-context-takeover Writer must show the OPPOSITE (no shrink), to
	// prove the difference is the takeover state, not the payload.
	w, _ := NewWriter(flate.DefaultCompression)
	a := len(w.Compress(nil, msg))
	b := len(w.Compress(nil, msg))
	if a != b {
		t.Fatalf("no-takeover Writer shrank (%d -> %d): control case leaked state", a, b)
	}
}

// --- Criterion 1/2/4: byte-identical round trip + independent wire check ------

// TestTakeoverRoundTrip compresses a sequence with a retained writer and
// decompresses it with a retained reader, asserting EVERY message round-trips
// byte-identically (criteria 1, 2). It additionally cross-checks the wire as a
// continuous DEFLATE stream via a plain flate.Reader (criterion 4 / A2): the
// dictionary is genuinely preserved across the 00 00 FF FF boundary.
func TestTakeoverRoundTrip(t *testing.T) {
	msgs := [][]byte{
		[]byte("first message: establishes the window with some shared phrases"),
		[]byte("second message: shares phrases with the first message window"),
		bytes.Repeat([]byte("third message repeats a lot a lot a lot "), 50),
		[]byte("fourth message: shares phrases with the first and third message"),
		incompressible(2048), // an incompressible message mid-stream must not desync
		[]byte("sixth message: shares phrases with the first message again, window intact"),
	}

	bodies := compressSeqTakeover(t, flate.DefaultCompression, msgs...)

	// (a) Decode via the retained TakeoverReader (Reset-with-dict strategy).
	r := NewTakeoverReader()
	for i, b := range bodies {
		got, err := r.Decompress(nil, b, 1<<20)
		if err != nil {
			t.Fatalf("TakeoverReader msg %d: %v", i, err)
		}
		if !bytes.Equal(got, msgs[i]) {
			t.Fatalf("TakeoverReader msg %d mismatch: got %d bytes, want %d", i, len(got), len(msgs[i]))
		}
	}

	// (b) Independent cross-check: the same bodies as one continuous DEFLATE
	// stream inflate to the concatenation of all messages (a streaming peer view).
	var want []byte
	for _, m := range msgs {
		want = append(want, m...)
	}
	if got := inflateContinuous(t, bodies); !bytes.Equal(got, want) {
		t.Fatalf("continuous-stream inflate mismatch: got %d bytes, want %d", len(got), len(want))
	}
}

// TestTakeoverDictIsLoadBearing proves the takeover stream genuinely depends on
// the cross-message dictionary: message 2's body does NOT decode correctly with
// a no-context-takeover reader (one that resets the dictionary to nil). If it
// did, the writer would not actually be using takeover.
func TestTakeoverDictIsLoadBearing(t *testing.T) {
	m0 := bytes.Repeat([]byte("shared dictionary content ABCDEFGH "), 100)
	m1 := bytes.Repeat([]byte("shared dictionary content ABCDEFGH "), 100) // identical → all back-refs
	bodies := compressSeqTakeover(t, flate.DefaultCompression, m0, m1)

	// A no-context-takeover Decompress of message 1 (no dictionary) must FAIL or
	// MISMATCH — message 1 back-references message 0, which isn't present.
	got, err := Decompress(nil, bodies[1], len(m1)+1024)
	if err == nil && bytes.Equal(got, m1) {
		t.Fatal("message 1 decoded correctly WITHOUT the dictionary — writer is not using context takeover")
	}

	// With the takeover reader (carries the dictionary) it decodes correctly.
	r := NewTakeoverReader()
	if _, err := r.Decompress(nil, bodies[0], 1<<20); err != nil {
		t.Fatalf("takeover msg0: %v", err)
	}
	g1, err := r.Decompress(nil, bodies[1], 1<<20)
	if err != nil || !bytes.Equal(g1, m1) {
		t.Fatalf("takeover msg1: err=%v equal=%v", err, bytes.Equal(g1, m1))
	}
}

// TestTakeoverOutputDecodesWithStdlibFlate is the criterion-4 conformance check
// at the codec level: maws's full-window (15-bit) takeover output is a valid
// DEFLATE stream that a standard stdlib flate inflater decodes — so any peer
// whose inflater uses a window >= 15 bits can read it. (The complementary fact —
// that a peer which negotiated a SMALLER inflater window could NOT, which is why
// maws declines reduced client_max_window_bits — is enforced and proven at
// the negotiation layer; see the root window-bits decline tests and ADR-0002.)
func TestTakeoverOutputDecodesWithStdlibFlate(t *testing.T) {
	msgs := [][]byte{
		incompressible(4096),
		bytes.Repeat([]byte("mix of repeated and "), 300),
		[]byte("trailing short message sharing earlier phrases: repeated and"),
	}
	bodies := compressSeqTakeover(t, flate.DefaultCompression, msgs...)
	var want []byte
	for _, m := range msgs {
		want = append(want, m...)
	}
	// A single, never-reset stdlib flate.Reader (a 32 KiB window) decodes the
	// concatenated takeover wire — the streaming-peer decode path.
	if got := inflateContinuous(t, bodies); !bytes.Equal(got, want) {
		t.Fatalf("stdlib flate could not decode the takeover wire: got %d bytes, want %d", len(got), len(want))
	}
}

// --- Criterion 2: empty messages, bounded memory, bomb cap -------------------

// TestTakeoverEmptyMessages: empty messages interleaved in a takeover stream
// round-trip (each is the single byte 0x00) and do not desync the window.
func TestTakeoverEmptyMessages(t *testing.T) {
	msgs := [][]byte{
		[]byte("warm the window with content content content"),
		{},
		[]byte("after an empty message the window is intact: content content"),
		{},
		{},
		[]byte("still intact: content content content"),
	}
	bodies := compressSeqTakeover(t, flate.DefaultCompression, msgs...)
	if !bytes.Equal(bodies[1], []byte{0x00}) {
		t.Fatalf("empty message body = % x, want 00", bodies[1])
	}
	r := NewTakeoverReader()
	for i, b := range bodies {
		got, err := r.Decompress(nil, b, 1<<20)
		if err != nil {
			t.Fatalf("msg %d: %v", i, err)
		}
		if !bytes.Equal(got, msgs[i]) {
			t.Fatalf("msg %d mismatch: got %d want %d", i, len(got), len(msgs[i]))
		}
	}
}

// TestTakeoverReaderDictBounded: the rolling preset dictionary never exceeds the
// 32 KiB window no matter how much total data flows — the documented per-conn
// memory bound (criterion 2). Tested with messages both larger and smaller than
// the window.
func TestTakeoverReaderDictBounded(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	r := NewTakeoverReader()
	for i := 0; i < 80; i++ {
		n := rng.Intn(20 * 1024) // up to 20 KiB; cumulative far exceeds 32 KiB
		msg := make([]byte, n)
		rng.Read(msg)
		body := w.Compress(nil, msg)
		got, err := r.Decompress(nil, body, 1<<20)
		if err != nil {
			t.Fatalf("iter %d: %v", i, err)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("iter %d round-trip mismatch", i)
		}
		if len(r.dict) > maxFlateWindow {
			t.Fatalf("iter %d: dict grew to %d, exceeds window bound %d", i, len(r.dict), maxFlateWindow)
		}
	}
	if cap(r.dict) > 4*maxFlateWindow {
		t.Fatalf("dict capacity %d unreasonably large (want bounded near %d)", cap(r.dict), maxFlateWindow)
	}
}

// TestTakeoverBombStillCapped: the zip-bomb cap applies on the takeover read
// path too — a tiny body inflating past the cap is rejected with ErrTooLarge,
// and the working buffer never approaches the bomb size.
func TestTakeoverBombStillCapped(t *testing.T) {
	w, _ := NewTakeoverWriter(flate.BestCompression)
	bomb := make([]byte, 32<<20) // 32 MiB of zeros
	body := w.Compress(nil, bomb)
	if len(body) > 1<<20 {
		t.Fatalf("bomb body %d too large for a meaningful test", len(body))
	}
	r := NewTakeoverReader()
	const cap = 1 << 20
	got, err := r.Decompress(nil, body, cap)
	if err != ErrTooLarge {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if len(got) != 0 {
		t.Fatalf("bomb output not truncated: %d bytes", len(got))
	}
}

// TestTakeoverErrorLeavesDictIntact: a corrupt message must error WITHOUT
// updating the dictionary, so a later valid message still decodes against the
// pre-error window (no corruption of cross-message state).
func TestTakeoverErrorLeavesDictIntact(t *testing.T) {
	m0 := bytes.Repeat([]byte("window content for later reference "), 100)
	m2 := bytes.Repeat([]byte("window content for later reference plus more "), 100)
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	b0 := append([]byte(nil), w.Compress(nil, m0)...)
	b2 := append([]byte(nil), w.Compress(nil, m2)...)

	r := NewTakeoverReader()
	if _, err := r.Decompress(nil, b0, 1<<20); err != nil {
		t.Fatalf("msg0: %v", err)
	}
	dictAfter0 := append([]byte(nil), r.dict...)

	// A garbage "message" between m0 and m2 must error and leave dict unchanged.
	if _, err := r.Decompress(nil, []byte{0xff, 0x00, 0x12}, 1<<20); err == nil {
		t.Fatal("garbage message did not error")
	}
	if !bytes.Equal(r.dict, dictAfter0) {
		t.Fatal("dictionary changed after a failed message — window corrupted")
	}

	// The next valid message (b2) still decodes against m0's window.
	got, err := r.Decompress(nil, b2, 1<<20)
	if err != nil || !bytes.Equal(got, m2) {
		t.Fatalf("msg2 after error: err=%v equal=%v", err, bytes.Equal(got, m2))
	}
}

// --- Criterion 5: retained state means fewer/bounded allocs per message -------

// TestTakeoverWriteAllocsAmortized: with a caller-reused dst buffer the retained
// TakeoverWriter compresses at 0 allocs/op in steady state (the writer and its
// flate state are retained, not pooled-and-reset per message). This is reported
// as the takeover write cost; it is at or below the no-takeover codec.
func TestTakeoverWriteAllocsAmortized(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race")
	}
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	src := bytes.Repeat([]byte("steady state message "), 64)
	dst := make([]byte, 0, 4096)
	// warm: establish window + grow dst once
	for i := 0; i < 4; i++ {
		dst = w.Compress(dst[:0], src)
	}
	allocs := testing.AllocsPerRun(200, func() {
		dst = w.Compress(dst[:0], src)
	})
	t.Logf("takeover write steady-state: %.2f allocs/op", allocs)
	if allocs != 0 {
		t.Errorf("takeover write = %.2f allocs/op, want 0 (retained writer + reused dst)", allocs)
	}
}

// TestTakeoverReadAllocsAmortized: with a caller-reused dst the retained
// TakeoverReader decompresses at a small bounded constant in steady state (the
// dictionary slide stays in-place once the window is full). Reported as the
// takeover read cost.
func TestTakeoverReadAllocsAmortized(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race")
	}
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	r := NewTakeoverReader()
	src := bytes.Repeat([]byte("steady state message "), 64)
	dst := make([]byte, 0, 8192)
	// warm: fill the dictionary window so updateDict slides in place, grow dst.
	for i := 0; i < 64; i++ {
		body := w.Compress(nil, src)
		var err error
		dst, err = r.Decompress(dst[:0], body, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
	}
	body := w.Compress(nil, src)
	allocs := testing.AllocsPerRun(200, func() {
		var err error
		dst, err = r.Decompress(dst[:0], body, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("takeover read steady-state: %.2f allocs/op", allocs)
	if allocs > 1 {
		t.Errorf("takeover read = %.2f allocs/op, want <= 1 (retained reader + bounded dict)", allocs)
	}
}

// --- Robustness: pool/sequence and fuzz --------------------------------------

// TestTakeoverLongSequence hammers a long, varied sequence to confirm writer and
// reader stay in lockstep across many messages and sizes.
func TestTakeoverLongSequence(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	r := NewTakeoverReader()
	for i := 0; i < 1000; i++ {
		n := rng.Intn(3000)
		msg := make([]byte, n)
		// mix repetitive and random so the window matters but stays valid
		for j := range msg {
			if rng.Intn(3) == 0 {
				msg[j] = byte(rng.Intn(256))
			} else {
				msg[j] = byte('a' + (j % 16))
			}
		}
		body := w.Compress(nil, msg)
		got, err := r.Decompress(nil, body, 1<<20)
		if err != nil {
			t.Fatalf("iter %d decompress: %v", i, err)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("iter %d round-trip mismatch at n=%d", i, n)
		}
	}
}

// TestTakeoverInvalidLevelRejected: NewTakeoverWriter rejects an out-of-range
// level, same as the no-takeover Writer.
func TestTakeoverInvalidLevelRejected(t *testing.T) {
	if _, err := NewTakeoverWriter(99); err == nil {
		t.Fatal("NewTakeoverWriter(99) = nil error, want an error")
	}
	if _, err := NewTakeoverWriter(-99); err == nil {
		t.Fatal("NewTakeoverWriter(-99) = nil error, want an error")
	}
}

func FuzzTakeoverRoundTrip(f *testing.F) {
	f.Add([]byte("a"), []byte("ab"), []byte("abc"))
	f.Add(bytes.Repeat([]byte("x"), 100), bytes.Repeat([]byte("xy"), 100), []byte{})
	f.Fuzz(func(t *testing.T, a, b, c []byte) {
		bodies := compressSeqTakeover(t, flate.DefaultCompression, a, b, c)
		r := NewTakeoverReader()
		for i, want := range [][]byte{a, b, c} {
			got, err := r.Decompress(nil, bodies[i], 1<<20+len(want))
			if err != nil {
				t.Fatalf("msg %d: %v", i, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("msg %d round-trip mismatch: %d vs %d bytes", i, len(got), len(want))
			}
		}
	})
}
