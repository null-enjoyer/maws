package utf8x

import (
	"bytes"
	"math/rand/v2"
	"strings"
	"testing"
	"unicode/utf8"
)

func corpus() []struct{ name, in string } {
	return []struct{ name, in string }{
		{"empty", ""},
		{"ascii", "hello, world"},
		{"ascii long", strings.Repeat("abcdefghijklmnop", 8)},
		{"2-byte min U+0080", "\xc2\x80"},
		{"2-byte cent U+00A2", "\xc2\xa2"},
		{"2-byte max U+07FF", "\xdf\xbf"},
		{"3-byte min boundary E0 A0 80 (U+0800)", "\xe0\xa0\x80"},
		{"3-byte euro U+20AC", "\xe2\x82\xac"},
		{"3-byte replacement char U+FFFD", "\xef\xbf\xbd"},
		{"3-byte last before surrogates ED 9F BF (U+D7FF)", "\xed\x9f\xbf"},
		{"3-byte first after surrogates EE 80 80 (U+E000)", "\xee\x80\x80"},
		{"3-byte max U+FFFF", "\xef\xbf\xbf"},
		{"4-byte min boundary F0 90 80 80 (U+10000)", "\xf0\x90\x80\x80"},
		{"4-byte emoji U+1F600", "\xf0\x9f\x98\x80"},
		{"4-byte max F4 8F BF BF (U+10FFFF)", "\xf4\x8f\xbf\xbf"},
		{"mixed widths", "a\xc3\xa9\xe2\x82\xac\xf0\x9f\x98\x80z \xe6\x97\xa5\xe6\x9c\xac\xe8\xaa\x9e!"},

		{"bare continuation 80", "\x80"},
		{"bare continuation BF", "\xbf"},
		{"continuation run", "\x80\x80\x80"},
		{"continuation after ascii", "abc\x80"},
		{"continuation after complete 2-byte", "\xc2\xa2\x80"},

		{"overlong 2-byte C0 80", "\xc0\x80"},
		{"overlong 2-byte C1 BF", "\xc1\xbf"},
		{"overlong slash C0 AF", "\xc0\xaf"},
		{"overlong 3-byte E0 80 80", "\xe0\x80\x80"},
		{"overlong 3-byte E0 9F BF", "\xe0\x9f\xbf"},
		{"overlong 4-byte F0 80 80 80", "\xf0\x80\x80\x80"},
		{"overlong 4-byte F0 8F BF BF", "\xf0\x8f\xbf\xbf"},

		{"surrogate min ED A0 80 (U+D800)", "\xed\xa0\x80"},
		{"surrogate max ED BF BF (U+DFFF)", "\xed\xbf\xbf"},
		{"surrogate pair CESU-8", "\xed\xa0\xbd\xed\xb2\xa9"},

		{"above max F4 90 80 80", "\xf4\x90\x80\x80"},
		{"lead F5", "\xf5\x80\x80\x80"},
		{"lead FE", "\xfe"},
		{"lead FF", "\xff"},

		{"2-byte lead then ascii", "\xc2A"},
		{"3-byte lead then ascii", "\xe2\x82A"},
		{"4-byte broken 3rd byte", "\xf0\x90\x28\xbc"},
		{"valid text then invalid", "hello\xc0\xafworld"},
		{"invalid then valid tail", "\xed\xa0\x80abcdefgh"},

		{"truncated 2-byte", "\xc2"},
		{"truncated 3-byte after 1", "\xe2"},
		{"truncated 3-byte after 2", "\xe2\x82"},
		{"truncated E0 boundary", "\xe0\xa0"},
		{"truncated 4-byte after 3", "\xf0\x90\x80"},
		{"truncated 4-byte lead only", "\xf4"},
		{"ascii then truncated emoji", "abc\xf0\x9f"},
	}
}

func TestZeroValueReady(t *testing.T) {
	var v Validator
	if !v.Done() {
		t.Error("zero-value Done() = false, want true (nothing pending)")
	}
	if !v.Feed([]byte("h\xc3\xa9llo")) {
		t.Error("zero-value Feed(valid) = false, want true")
	}
	if !v.Done() {
		t.Error("Done() after complete valid input = false, want true")
	}
}

func TestEmptyFeed(t *testing.T) {
	var v Validator
	if !v.Feed(nil) || !v.Feed([]byte{}) {
		t.Error("Feed(empty) on fresh validator = false, want true")
	}
	if !v.Done() {
		t.Error("Done() after empty feeds = false, want true")
	}
	if !v.Feed([]byte{0xC3}) {
		t.Fatal("Feed(C3) = false, want true (incomplete, not invalid)")
	}
	if !v.Feed(nil) {
		t.Error("Feed(nil) mid-sequence = false, want true")
	}
	if v.Done() {
		t.Error("Done() mid-sequence = true, want false")
	}
	if !v.Feed([]byte{0xA9}) || !v.Done() {
		t.Error("completing the sequence after an empty feed failed")
	}
}

func TestStaysInvalidUntilReset(t *testing.T) {
	var v Validator
	if v.Feed([]byte{0xFF}) {
		t.Fatal("Feed(FF) = true, want false")
	}
	if v.Feed([]byte("abc")) {
		t.Error("Feed(valid) after invalid = true, want false (sticky)")
	}
	if v.Feed(nil) {
		t.Error("Feed(empty) after invalid = true, want false (sticky)")
	}
	if v.Done() {
		t.Error("Done() after invalid = true, want false")
	}
	v.Reset()
	if !v.Feed([]byte("abc")) || !v.Done() {
		t.Error("Reset did not restore the validator to a working state")
	}
	if !v.Feed([]byte{0xF0, 0x90}) {
		t.Fatal("Feed(F0 90) = false, want true")
	}
	v.Reset()
	if !v.Done() {
		t.Error("Done() after Reset of pending sequence = false, want true")
	}
}

func TestFeedNoAllocs(t *testing.T) {
	ascii := bytes.Repeat([]byte("abcdefgh"), 128)
	multi := multibytePayload(1024)
	bad := []byte{0xED, 0xA0, 0x80}
	var v Validator
	wrongVerdict := false
	allocs := testing.AllocsPerRun(200, func() {
		v.Reset()
		if !v.Feed(ascii) || !v.Feed(multi) || !v.Done() {
			wrongVerdict = true
		}
		if v.Feed(bad) || v.Feed(ascii) {
			wrongVerdict = true
		}
	})
	if wrongVerdict {
		t.Fatal("validator returned a wrong verdict during the alloc run")
	}
	if allocs != 0 {
		t.Errorf("Feed allocates %v allocs/op, want 0", allocs)
	}
}

func TestCorpusMatchesStdlib(t *testing.T) {
	for _, tc := range corpus() {
		var v Validator
		got := v.Feed([]byte(tc.in)) && v.Done()
		want := utf8.Valid([]byte(tc.in))
		if got != want {
			t.Errorf("%s: one-shot verdict = %v, utf8.Valid = %v (input %q)",
				tc.name, got, want, tc.in)
		}
	}
}

func TestRejectionClasses(t *testing.T) {
	cases := []struct {
		name     string
		in       string
		wantFeed bool
		wantDone bool
	}{
		{"surrogate ED A0 80", "\xed\xa0\x80", false, false},
		{"surrogate ED BF BF", "\xed\xbf\xbf", false, false},
		{"overlong C0 80", "\xc0\x80", false, false},
		{"overlong E0 80 80", "\xe0\x80\x80", false, false},
		{"overlong F0 80 80 80", "\xf0\x80\x80\x80", false, false},
		{"above max F4 90 80 80", "\xf4\x90\x80\x80", false, false},
		{"lead F5", "\xf5", false, false},
		{"bare continuation", "\x80", false, false},
		{"misplaced continuation", "ab\x80", false, false},
		{"truncated at end", "\xe2\x82", true, false},
		{"boundary E0 A0 80 ok", "\xe0\xa0\x80", true, true},
		{"boundary ED 9F BF ok", "\xed\x9f\xbf", true, true},
		{"boundary EE 80 80 ok", "\xee\x80\x80", true, true},
		{"boundary F4 8F BF BF ok", "\xf4\x8f\xbf\xbf", true, true},
	}
	for _, tc := range cases {
		var v Validator
		gotFeed := v.Feed([]byte(tc.in))
		gotDone := v.Done()
		if gotFeed != tc.wantFeed || gotDone != tc.wantDone {
			t.Errorf("%s: Feed=%v Done=%v, want Feed=%v Done=%v (input %q)",
				tc.name, gotFeed, gotDone, tc.wantFeed, tc.wantDone, tc.in)
		}
	}
}

func TestIncrementalMatchesOneShot(t *testing.T) {
	for _, tc := range corpus() {
		in := []byte(tc.in)
		var ref Validator
		refFeed := ref.Feed(in)
		refDone := ref.Done()

		for i := 0; i <= len(in); i++ {
			var v Validator
			ok := v.Feed(in[:i]) && v.Feed(in[i:])
			if ok != refFeed || v.Done() != refDone {
				t.Fatalf("%s: 2-way split at %d: Feed=%v Done=%v, one-shot Feed=%v Done=%v",
					tc.name, i, ok, v.Done(), refFeed, refDone)
			}
		}
		for i := 0; i <= len(in); i++ {
			for j := i; j <= len(in); j++ {
				var v Validator
				ok := v.Feed(in[:i]) && v.Feed(in[i:j]) && v.Feed(in[j:])
				if ok != refFeed || v.Done() != refDone {
					t.Fatalf("%s: 3-way split at (%d,%d): Feed=%v Done=%v, one-shot Feed=%v Done=%v",
						tc.name, i, j, ok, v.Done(), refFeed, refDone)
				}
			}
		}
	}
}

func TestRandomCrossCheck(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x6f72, 0x696c))
	for iter := 0; iter < 5000; iter++ {
		var buf []byte
		for j, n := 0, rng.IntN(24); j < n; j++ {
			switch rng.IntN(3) {
			case 0:
				buf = append(buf, byte(rng.IntN(256)))
			case 1:
				buf = utf8.AppendRune(buf, rune(rng.IntN(0x110000)))
			case 2:
				buf = append(buf, byte(0x80+rng.IntN(0x80)))
			}
		}
		want := utf8.Valid(buf)
		var v Validator
		got := v.Feed(buf) && v.Done()
		if got != want {
			t.Fatalf("iter %d: verdict = %v, utf8.Valid = %v (input %q)", iter, got, want, buf)
		}
		k := rng.IntN(len(buf) + 1)
		var s Validator
		split := s.Feed(buf[:k]) && s.Feed(buf[k:]) && s.Done()
		if split != want {
			t.Fatalf("iter %d: split-at-%d verdict = %v, utf8.Valid = %v (input %q)", iter, k, split, want, buf)
		}
	}
}

func TestFailFast(t *testing.T) {
	cases := []struct {
		name  string
		chunk []byte
	}{
		{"surrogate detected at 2nd byte", []byte{0xED, 0xA0}},
		{"above-max detected at 2nd byte", []byte{0xF4, 0x90}},
		{"overlong E0 detected at 2nd byte", []byte{0xE0, 0x80}},
		{"overlong F0 detected at 2nd byte", []byte{0xF0, 0x8F}},
		{"C0 rejected at lead", []byte{0xC0}},
		{"F5 rejected at lead", []byte{0xF5}},
		{"bare continuation", []byte{0x80}},
		{"invalid early in long pending message", append([]byte{0xC0, 0xAF}, bytes.Repeat([]byte("x"), 100)...)},
	}
	for _, tc := range cases {
		var v Validator
		if v.Feed(tc.chunk) {
			t.Errorf("%s: Feed(% x) = true, want false before message end (fail-fast)", tc.name, tc.chunk)
		}
	}
}

func TestPendingSequenceResumes(t *testing.T) {
	var v Validator
	if !v.Feed([]byte{0xF0, 0x90, 0x80}) {
		t.Fatal("Feed(F0 90 80) = false, want true (pending, not invalid)")
	}
	if v.Done() {
		t.Error("Done() mid-codepoint = true, want false")
	}
	if !v.Feed([]byte{0x80}) {
		t.Error("Feed(final continuation) = false, want true")
	}
	if !v.Done() {
		t.Error("Done() after completed codepoint = false, want true")
	}
}

func multibytePayload(size int) []byte {
	const unit = "h\xc3\xa9llo w\xc3\xb6rld \xe2\x82\xac\xf0\x9f\x98\x80 \xe6\x97\xa5\xe6\x9c\xac\xe8\xaa\x9e "
	b := []byte(strings.Repeat(unit, size/len(unit)+1))[:size]
	for len(b) > 0 && !utf8.Valid(b) {
		b = b[:len(b)-1]
	}
	return b
}

var benchSink bool

func BenchmarkFeedASCII1K(b *testing.B) {
	p := bytes.Repeat([]byte("abcdefgh"), 128)
	var v Validator
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		v.Reset()
		benchSink = v.Feed(p)
	}
	if !benchSink {
		b.Fatal("payload reported invalid")
	}
}

func BenchmarkFeedMultibyte1K(b *testing.B) {
	p := multibytePayload(1024)
	var v Validator
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		v.Reset()
		benchSink = v.Feed(p)
	}
	if !benchSink {
		b.Fatal("payload reported invalid")
	}
}

func BenchmarkStdlibValidASCII1K(b *testing.B) {
	p := bytes.Repeat([]byte("abcdefgh"), 128)
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		benchSink = utf8.Valid(p)
	}
	if !benchSink {
		b.Fatal("payload reported invalid")
	}
}

func BenchmarkStdlibValidMultibyte1K(b *testing.B) {
	p := multibytePayload(1024)
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		benchSink = utf8.Valid(p)
	}
	if !benchSink {
		b.Fatal("payload reported invalid")
	}
}
