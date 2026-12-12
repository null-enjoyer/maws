package pmd

import (
	"bytes"
	"compress/flate"
	"io"
	"math/rand"
	"testing"
)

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
	if err != nil && err != io.ErrUnexpectedEOF {
		t.Fatalf("inflateContinuous: %v", err)
	}
	return got
}

func TestTakeoverCompressionRatio(t *testing.T) {
	msg := incompressible(2048)

	noTakeover, err := Compress(nil, msg, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	if len(noTakeover) < len(msg)*9/10 {
		t.Fatalf("baseline message compressed standalone to %d/%d - not high-entropy enough to prove takeover",
			len(noTakeover), len(msg))
	}

	const n = 6
	seq := make([][]byte, n)
	for i := range seq {
		seq[i] = msg
	}
	bodies := compressSeqTakeover(t, flate.DefaultCompression, seq...)

	if len(bodies[0]) < len(noTakeover)/2 {
		t.Fatalf("first message already tiny (%d vs no-takeover %d) - test not exercising takeover",
			len(bodies[0]), len(noTakeover))
	}
	last := bodies[n-1]
	t.Logf("ratio: no-takeover=%d, takeover msg0=%d, takeover msg%d=%d (%.1fx smaller than no-takeover)",
		len(noTakeover), len(bodies[0]), n-1, len(last), float64(len(noTakeover))/float64(len(last)))
	if len(last) >= len(noTakeover)/10 {
		t.Fatalf("takeover message %d compressed to %d bytes, want << no-takeover %d (cross-message state not used)",
			n-1, len(last), len(noTakeover))
	}
}

func TestTakeoverWriterRetainsAcrossMessages(t *testing.T) {
	msg := bytes.Repeat([]byte("retain this window "), 200)
	bodies := compressSeqTakeover(t, flate.DefaultCompression, msg, msg)
	if len(bodies[1]) >= len(bodies[0]) {
		t.Fatalf("second message (%d) not smaller than first (%d): dictionary was reset (no takeover)",
			len(bodies[1]), len(bodies[0]))
	}
	w, _ := NewWriter(flate.DefaultCompression)
	a := len(w.Compress(nil, msg))
	b := len(w.Compress(nil, msg))
	if a != b {
		t.Fatalf("no-takeover Writer shrank (%d -> %d): control case leaked state", a, b)
	}
}

func TestTakeoverRoundTrip(t *testing.T) {
	msgs := [][]byte{
		[]byte("first message: establishes the window with some shared phrases"),
		[]byte("second message: shares phrases with the first message window"),
		bytes.Repeat([]byte("third message repeats a lot a lot a lot "), 50),
		[]byte("fourth message: shares phrases with the first and third message"),
		incompressible(2048),
		[]byte("sixth message: shares phrases with the first message again, window intact"),
	}

	bodies := compressSeqTakeover(t, flate.DefaultCompression, msgs...)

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

	var want []byte
	for _, m := range msgs {
		want = append(want, m...)
	}
	if got := inflateContinuous(t, bodies); !bytes.Equal(got, want) {
		t.Fatalf("continuous-stream inflate mismatch: got %d bytes, want %d", len(got), len(want))
	}
}

func TestTakeoverDictIsLoadBearing(t *testing.T) {
	m0 := bytes.Repeat([]byte("shared dictionary content ABCDEFGH "), 100)
	m1 := bytes.Repeat([]byte("shared dictionary content ABCDEFGH "), 100)
	bodies := compressSeqTakeover(t, flate.DefaultCompression, m0, m1)

	got, err := Decompress(nil, bodies[1], len(m1)+1024)
	if err == nil && bytes.Equal(got, m1) {
		t.Fatal("message 1 decoded correctly WITHOUT the dictionary - writer is not using context takeover")
	}

	r := NewTakeoverReader()
	if _, err := r.Decompress(nil, bodies[0], 1<<20); err != nil {
		t.Fatalf("takeover msg0: %v", err)
	}
	g1, err := r.Decompress(nil, bodies[1], 1<<20)
	if err != nil || !bytes.Equal(g1, m1) {
		t.Fatalf("takeover msg1: err=%v equal=%v", err, bytes.Equal(g1, m1))
	}
}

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
	if got := inflateContinuous(t, bodies); !bytes.Equal(got, want) {
		t.Fatalf("stdlib flate could not decode the takeover wire: got %d bytes, want %d", len(got), len(want))
	}
}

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

func TestTakeoverReaderDictBounded(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	r := NewTakeoverReader()
	for i := 0; i < 80; i++ {
		n := rng.Intn(20 * 1024)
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

func TestTakeoverBombStillCapped(t *testing.T) {
	w, _ := NewTakeoverWriter(flate.BestCompression)
	bomb := make([]byte, 32<<20)
	body := w.Compress(nil, bomb)
	if len(body) > 1<<20 {
		t.Fatalf("bomb body %d too large for a meaningful test", len(body))
	}
	r := NewTakeoverReader()
	const maxSize = 1 << 20
	got, err := r.Decompress(nil, body, maxSize)
	if err != ErrTooLarge {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if len(got) != 0 {
		t.Fatalf("bomb output not truncated: %d bytes", len(got))
	}
}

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

	if _, err := r.Decompress(nil, []byte{0xff, 0x00, 0x12}, 1<<20); err == nil {
		t.Fatal("garbage message did not error")
	}
	if !bytes.Equal(r.dict, dictAfter0) {
		t.Fatal("dictionary changed after a failed message - window corrupted")
	}

	got, err := r.Decompress(nil, b2, 1<<20)
	if err != nil || !bytes.Equal(got, m2) {
		t.Fatalf("msg2 after error: err=%v equal=%v", err, bytes.Equal(got, m2))
	}
}

func TestTakeoverWriteAllocsAmortized(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race")
	}
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	src := bytes.Repeat([]byte("steady state message "), 64)
	dst := make([]byte, 0, 4096)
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

func TestTakeoverReadAllocsAmortized(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race")
	}
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	r := NewTakeoverReader()
	src := bytes.Repeat([]byte("steady state message "), 64)
	dst := make([]byte, 0, 8192)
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

func TestTakeoverLongSequence(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	w, _ := NewTakeoverWriter(flate.DefaultCompression)
	r := NewTakeoverReader()
	for i := 0; i < 1000; i++ {
		n := rng.Intn(3000)
		msg := make([]byte, n)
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

func TestTakeoverWindowAfterOversizedMessage(t *testing.T) {
	w, err := NewTakeoverWriter(flate.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
	if w.Level() != flate.BestSpeed {
		t.Fatalf("level %d", w.Level())
	}
	r := NewTakeoverReader()
	large := incompressible(2 * maxFlateWindow)
	for _, body := range [][]byte{large, large[len(large)-4096:], large} {
		wire := w.Compress(nil, body)
		out, err := r.Decompress([]byte("prefix"), wire, len(body))
		if err != nil || !bytes.Equal(out, append([]byte("prefix"), body...)) {
			t.Fatalf("length %d: %v", len(body), err)
		}
		if len(r.dict) != maxFlateWindow {
			t.Fatalf("dictionary length %d", len(r.dict))
		}
	}
}
