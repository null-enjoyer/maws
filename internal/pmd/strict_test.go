package pmd

import (
	"bytes"
	"compress/flate"
	"encoding/hex"
	"fmt"
	"math"
	"math/bits"
	"math/rand"
	"runtime"
	"strings"
	"testing"
)

// strictBackends build the flate readers the scan path is compared with
var strictBackends = []func() flateReader{newFlateReader}

type strictCase struct {
	name  string
	wire  []byte
	plain int // expected output size when valid, else a size hint for limits
}

type strictBits struct {
	buf []byte
	acc uint64
	n   uint
}

func (b *strictBits) put(v uint64, n uint) {
	b.acc |= v << b.n
	b.n += n
	for b.n >= 8 {
		b.buf = append(b.buf, byte(b.acc))
		b.acc >>= 8
		b.n -= 8
	}
}

// code writes a Huffman code most significant bit first
func (b *strictBits) code(c, n uint) {
	b.put(uint64(bits.Reverse16(uint16(c))>>(16-n)), n)
}

func (b *strictBits) bytes() []byte {
	if b.n > 0 {
		b.buf = append(b.buf, byte(b.acc))
		b.acc, b.n = 0, 0
	}
	return b.buf
}

// flushHeader writes the stripped empty stored block header and pads
func (b *strictBits) flushHeader() []byte {
	b.put(0, 3)
	return b.bytes()
}

func (b *strictBits) fixedLit(v int) {
	switch {
	case v < 144:
		b.code(uint(0x30+v), 8)
	case v < 256:
		b.code(uint(0x190+v-144), 9)
	case v < 280:
		b.code(uint(v-256), 7)
	default:
		b.code(uint(0xc0+v-280), 8)
	}
}

func lengthSymbol(length int) (sym int, extra uint64, nb uint) {
	if length == 258 {
		return 285, 0, 0
	}
	for i := len(lengthBases) - 2; i >= 0; i-- {
		if lengthBases[i] <= length {
			sym = 257 + i
			if sym >= 265 {
				nb = uint(sym-261) / 4
			}
			return sym, uint64(length - lengthBases[i]), nb
		}
	}
	panic("bad length")
}

func distSymbol(d int) (sym int, extra uint64, nb uint) {
	if d <= 4 {
		return d - 1, 0, 0
	}
	for sym = 4; sym < 30; sym++ {
		nb = uint(sym)/2 - 1
		base := 1<<(nb+1) + 1 + (sym&1)<<nb
		if d < base+1<<nb {
			return sym, uint64(d - base), nb
		}
	}
	panic("bad distance")
}

func (b *strictBits) fixedMatch(length, d int) {
	sym, extra, nb := lengthSymbol(length)
	b.fixedLit(sym)
	b.put(extra, nb)
	dsym, dextra, dnb := distSymbol(d)
	b.code(uint(dsym), 5)
	b.put(dextra, dnb)
}

// canonical returns canonical codes for lengths, incomplete codes included
func canonical(lengths []uint8) []uint {
	var count [16]int
	for _, n := range lengths {
		count[n]++
	}
	count[0] = 0
	var next [16]uint
	code := uint(0)
	for n := 1; n < 16; n++ {
		code = (code + uint(count[n-1])) << 1
		next[n] = code
	}
	codes := make([]uint, len(lengths))
	for i, n := range lengths {
		if n != 0 {
			codes[i] = next[n]
			next[n]++
		}
	}
	return codes
}

// dynamicHeader writes a dynamic block header with raw field values and
// returns the literal and distance codes
func (b *strictBits) dynamicHeader(final bool, lit, dist []uint8, hlit, hdist int) ([]uint, []uint) {
	if final {
		b.put(1, 1)
	} else {
		b.put(0, 1)
	}
	b.put(2, 2)
	b.put(uint64(hlit), 5)
	b.put(uint64(hdist), 5)
	b.put(15, 4)
	// 13 code-length symbols of length 4 and 6 of length 5 form a complete code
	var clen [19]uint8
	for i := range clen {
		clen[i] = 4
		if i >= 13 {
			clen[i] = 5
		}
	}
	for _, i := range boundaryCodeOrder {
		b.put(uint64(clen[i]), 3)
	}
	cc := canonical(clen[:])
	all := make([]uint8, hlit+257+hdist+1)
	copy(all, lit)
	copy(all[hlit+257:], dist)
	for _, n := range all {
		b.code(cc[n], uint(clen[n]))
	}
	return canonical(lit), canonical(dist)
}

func strictCrafted() []strictCase {
	var cases []strictCase
	add := func(name string, plain int, wire []byte) {
		cases = append(cases, strictCase{name, wire, plain})
	}
	fixed := func(final bool, body func(b *strictBits)) *strictBits {
		b := &strictBits{}
		if final {
			b.put(1, 1)
		} else {
			b.put(0, 1)
		}
		b.put(1, 2)
		body(b)
		b.fixedLit(256)
		return b
	}
	add("fixed_overlap", 7, fixed(false, func(b *strictBits) {
		b.fixedLit('a')
		b.fixedLit('b')
		b.fixedMatch(5, 2)
	}).flushHeader())
	add("fixed_dist_beyond_output", 4, fixed(false, func(b *strictBits) {
		b.fixedLit('a')
		b.fixedMatch(3, 2)
	}).flushHeader())
	add("fixed_dist_exact_output", 4, fixed(false, func(b *strictBits) {
		b.fixedLit('a')
		b.fixedMatch(3, 1)
	}).flushHeader())
	add("fixed_long_runs", 1+258*40, fixed(false, func(b *strictBits) {
		b.fixedLit('z')
		for range 40 {
			b.fixedMatch(258, 1)
		}
	}).flushHeader())
	add("fixed_far_dist", 40000, fixed(false, func(b *strictBits) {
		for i := range 32768 {
			b.fixedLit(int(byte(i*7 + i>>8)))
		}
		b.fixedMatch(258, 32768)
		for range 26 {
			b.fixedMatch(258, 32767)
		}
		for range 7232 - 258*27 {
			b.fixedLit('q')
		}
	}).flushHeader())
	add("fixed_length_286", 4, fixed(false, func(b *strictBits) {
		b.fixedLit('a')
		b.fixedLit(286)
	}).flushHeader())
	add("fixed_dist_30", 4, fixed(false, func(b *strictBits) {
		b.fixedLit('a')
		b.fixedLit(257)
		b.code(30, 5)
	}).flushHeader())
	nonzeroPad := fixed(true, func(b *strictBits) { b.fixedLit('a') })
	nonzeroPad.put(1, 1)
	add("final_nonzero_padding", 1, append(nonzeroPad.bytes(), 0))
	twoStreams := fixed(true, func(b *strictBits) {
		for _, c := range []byte("abcdef") {
			b.fixedLit(int(c))
		}
	})
	twoStreams.bytes()
	second := fixed(false, func(b *strictBits) { b.fixedMatch(6, 6) })
	add("stream_history_carry", 12, append(twoStreams.bytes(), second.flushHeader()...))
	beyond := fixed(true, func(b *strictBits) { b.fixedLit('a') })
	beyond.bytes()
	second = fixed(false, func(b *strictBits) { b.fixedMatch(3, 2) })
	add("stream_history_short", 4, append(beyond.bytes(), second.flushHeader()...))
	add("final_stream_no_flush", 1, fixed(true, func(b *strictBits) { b.fixedLit('a') }).bytes())

	dyn := func(name string, plain int, lit, dist []uint8, hlit, hdist int, body func(b *strictBits, lc, dc []uint)) {
		b := &strictBits{}
		lc, dc := b.dynamicHeader(false, lit, dist, hlit, hdist)
		body(b, lc, dc)
		add(name, plain, b.flushHeader())
	}
	lit := make([]uint8, 257)
	lit['a'], lit[256] = 1, 1
	dyn("dynamic_two_symbols", 3, lit, nil, 0, 0, func(b *strictBits, lc, _ []uint) {
		for range 3 {
			b.code(lc['a'], 1)
		}
		b.code(lc[256], 1)
	})
	incomplete := make([]uint8, 257)
	incomplete['a'], incomplete[256] = 1, 2
	dyn("dynamic_incomplete_literal", 2, incomplete, nil, 0, 0, func(b *strictBits, lc, _ []uint) {
		b.code(lc['a'], 1)
		b.code(lc['a'], 1)
		b.code(lc[256], 2)
	})
	matchLit := make([]uint8, 258)
	matchLit['a'], matchLit[256], matchLit[257] = 1, 2, 2
	dyn("dynamic_single_distance", 4, matchLit, []uint8{1}, 1, 0, func(b *strictBits, lc, dc []uint) {
		b.code(lc['a'], 1)
		b.code(lc[257], 2)
		b.code(dc[0], 1)
		b.code(lc[256], 2)
	})
	dyn("dynamic_single_distance_unused_bit", 4, matchLit, []uint8{1}, 1, 0, func(b *strictBits, lc, dc []uint) {
		b.code(lc['a'], 1)
		b.code(lc[257], 2)
		b.code(1, 1)
		b.code(lc[256], 2)
	})
	dyn("dynamic_incomplete_unused_distance", 1, matchLit, []uint8{2}, 1, 0, func(b *strictBits, lc, _ []uint) {
		b.code(lc['a'], 1)
		b.code(lc[256], 2)
	})
	dyn("dynamic_empty_distance", 1, lit, nil, 0, 0, func(b *strictBits, lc, _ []uint) {
		b.code(lc['a'], 1)
		b.code(lc[256], 1)
	})
	for _, hdist := range []int{29, 30, 31} {
		dyn(fmt.Sprintf("dynamic_hdist_%d", hdist), 1, lit, nil, 0, hdist, func(b *strictBits, lc, _ []uint) {
			b.code(lc['a'], 1)
			b.code(lc[256], 1)
		})
	}
	for _, hlit := range []int{29, 30, 31} {
		dyn(fmt.Sprintf("dynamic_hlit_%d", hlit), 1, lit, nil, hlit, 0, func(b *strictBits, lc, _ []uint) {
			b.code(lc['a'], 1)
			b.code(lc[256], 1)
		})
	}
	// Code-length code with one code of length 1 and the rest absent
	b := &strictBits{}
	b.put(0, 1)
	b.put(2, 2)
	b.put(0, 5)
	b.put(0, 5)
	b.put(0, 4)
	b.put(0, 3)
	b.put(0, 3)
	b.put(1, 3)
	b.put(0, 3)
	add("dynamic_degenerate_code_lengths", 1, b.flushHeader())

	add("stored_into_tail", 5, []byte{0, 5, 0, 250, 255, 'A'})
	add("stored_bad_nlen", 1, []byte{0, 1, 0, 0xfe, 0xfe, 'A', 0})
	add("stored_exact", 1, []byte{0, 1, 0, 0xfe, 0xff, 'A', 0})
	add("stored_final_then_flush", 1, []byte{1, 1, 0, 0xfe, 0xff, 'A', 0})
	add("reserved_type", 1, []byte{0x06, 0})
	return cases
}

// strictGenerated compresses deterministic payloads through compress/flate
// with frequent flushes and mid-message final blocks
func strictGenerated() []strictCase {
	rng := rand.New(rand.NewSource(7692))
	var cases []strictCase
	payload := func(n int) []byte {
		p := make([]byte, n)
		words := []string{"alpha", "\"id\":", "beta", "{\"k\":[1,2,3]}", "  ", "\n", "gamma"}
		for i := 0; i < n; {
			if rng.Intn(4) == 0 {
				p[i] = byte(rng.Intn(256))
				i++
				continue
			}
			i += copy(p[i:], words[rng.Intn(len(words))])
		}
		return p
	}
	for i := range 120 {
		level := []int{-2, -1, 0, 1, 2, 5, 9}[i%7]
		n := []int{0, 1, 5, 100, 1000, 4096, 40000, 70000}[i%8]
		plain := payload(n)
		var wire bytes.Buffer
		w, _ := flate.NewWriter(&wire, level)
		history := []byte(nil)
		for len(plain) > 0 {
			k := min(len(plain), 1+rng.Intn(20000))
			_, _ = w.Write(plain[:k])
			history = append(history, plain[:k]...)
			plain = plain[k:]
			switch rng.Intn(4) {
			case 0:
				_ = w.Flush()
			case 1:
				_ = w.Close()
				dict := history[max(0, len(history)-32768):]
				w, _ = flate.NewWriterDict(&wire, level, dict)
			}
		}
		_ = w.Flush()
		body := wire.Bytes()[:wire.Len()-4]
		cases = append(cases, strictCase{fmt.Sprintf("generated_%d_level%d_n%d", i, level, n), body, len(history)})
	}
	return cases
}

func strictSaved() []strictCase {
	var cases []strictCase
	for i, s := range []string{"", "00", "01", "0300", "0200", "0600", "f248cdc9c90700", "f348cdc9c90700", "000100feff61", "000100feff6100", "04000000", "ff", "f248cdc9c907000000ffff",
		"ecc8b10980400c00c0557e0187d2d83c8a81c4c6ed9de3e1da8bcaeeedb833ae71ce78673e7b7d03638c31c618638c31c618638c31c618e365f80f0000ffffecc8310d00000080a0feadcde1c60bc618638c31c618638c31c618638c31c6772e",
		"000500faff48656c6c6f00", "f348cdc9c9070000", "f24805000000ffffcac9c90700", "f348cdc9c90700f348cdc9c9070000",
		"04e00190244992244922b1a87964f5ec3d0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003c6af7bedfdfbffffef77fffeffffbfffdff01",
		"05e00190244992244922b1a87964f5ec3d0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003c6af7bedfdfbffffef77fffeffffbfffdff0100",
		"04c05b92ab201006e0f759c5d4ffdca90205d1de0da33d89f1d206508f49",
	} {
		wire, _ := hex.DecodeString(s)
		cases = append(cases, strictCase{fmt.Sprintf("saved_%d", i), wire, 13800})
	}
	return cases
}

// strictMutations returns the wire plus prefixes and single-bit flips, all of
// them for short inputs and the ends plus a sample for long ones
func strictMutations(wire []byte) [][]byte {
	exhaustive := len(wire) <= 64
	inputs := [][]byte{wire}
	for i := range len(wire) {
		if exhaustive || i < 24 || i >= len(wire)-24 || i%(len(wire)/24+1) == 0 {
			inputs = append(inputs, wire[:i])
		}
	}
	for i := range wire {
		if !exhaustive && i >= 4 && i < len(wire)-4 && i%(len(wire)/8+1) != 0 {
			continue
		}
		for bit := range 8 {
			m := append([]byte(nil), wire...)
			m[i] ^= 1 << bit
			inputs = append(inputs, m)
		}
	}
	return inputs
}

type strictStats struct {
	cases, accepted, direct, fallbackValid int
}

// strictSameBacking reports whether a and b share a backing array
func strictSameBacking(a, b []byte) bool {
	if cap(a) == 0 || cap(b) == 0 {
		return cap(a) == 0 && cap(b) == 0
	}
	return &a[:cap(a)][0] == &b[:cap(b)][0]
}

// strictCompare checks one-pass decoding against the scan path for one input.
// Success must match in bytes, capacity and whether the result reuses dst.
// Rejection must match in error value, keep dst's length and prefix, and a
// rejection the decoder names itself must be the scan path's error.
func strictCompare(t testing.TB, st *strictStats, fused *Reader, refs []*Reader, name string, wire []byte, limit, spare int) {
	t.Helper()
	prefix := []byte("prefix")
	mk := func() []byte {
		d := make([]byte, len(prefix), len(prefix)+spare)
		for i := range d[:cap(d)] {
			d[:cap(d)][i] = byte(i*7 + 3)
		}
		copy(d, prefix)
		return d
	}
	d0 := mk()
	out, derr := fused.strict.decode(d0, wire, limit)
	ok := derr == nil
	if !ok && (len(out) != len(d0) || cap(out) != cap(d0) || !strictSameBacking(out, d0)) {
		t.Fatalf("%s limit%d spare%d: rejection did not return dst", name, limit, spare)
	}
	for i, ref := range refs {
		st.cases++
		d1, d2 := mk(), mk()
		want, werr := ref.inflateScanned(d2, wire, nil, limit)
		got, gerr := ref.Decompress(d1, wire, limit)
		same := fmt.Sprintf("%T:%v", gerr, gerr) == fmt.Sprintf("%T:%v", werr, werr) &&
			string(got[:min(len(got), len(prefix))]) == string(prefix)
		if werr == nil {
			same = same && bytes.Equal(got, want) && cap(got) == cap(want) &&
				strictSameBacking(got, d1) == strictSameBacking(want, d2)
		} else {
			same = same && len(got) == len(prefix) && len(want) == len(prefix)
		}
		if !same {
			t.Fatalf("%s backend%d limit%d spare%d: got (%d,cap%d,%v), scan path (%d,cap%d,%v)", name, i, limit, spare, len(got), cap(got), gerr, len(want), cap(want), werr)
		}
		if ok && (werr != nil || !bytes.Equal(out, want) || cap(out) != cap(want) || strictSameBacking(out, d0) != strictSameBacking(want, d2)) {
			t.Fatalf("%s backend%d limit%d spare%d: one-pass accepted %d bytes, scan path (%d,%v)", name, i, limit, spare, len(out), len(want), werr)
		}
		if !ok && derr != errRescan && fmt.Sprintf("%T:%v", derr, derr) != fmt.Sprintf("%T:%v", werr, werr) {
			t.Fatalf("%s backend%d limit%d spare%d: one-pass reported %v, scan path %v", name, i, limit, spare, derr, werr)
		}
		if i == 0 && !ok && werr == nil {
			st.fallbackValid++
		}
	}
	switch {
	case ok:
		st.accepted++
	case derr != errRescan:
		st.direct++
	}
}

// strictStride samples the exhaustive sweep under -race and -short, where it
// would otherwise dominate the package's test time
func strictStride() int {
	switch {
	case raceEnabled:
		return 101
	case testing.Short():
		return 11
	}
	return 1
}

func strictReaders() (*Reader, []*Reader) {
	var refs []*Reader
	for _, f := range strictBackends {
		refs = append(refs, &Reader{inflater: inflater{fr: f()}})
	}
	return newReader(), refs
}

func TestStrictInflateMatchesScanPath(t *testing.T) {
	fused, refs := strictReaders()
	var st strictStats
	var all []strictCase
	all = append(all, strictCrafted()...)
	all = append(all, strictSaved()...)
	all = append(all, strictGenerated()...)
	stride, n := strictStride(), 0
	for _, c := range all {
		for j, wire := range strictMutations(c.wire) {
			for _, limit := range []int{0, 1, c.plain - 1, c.plain, c.plain + 1} {
				if limit < 0 {
					continue
				}
				for _, spare := range []int{0, 1, c.plain} {
					// The unmutated wire always runs, the rest is sampled
					if n++; j != 0 && n%stride != 0 {
						continue
					}
					strictCompare(t, &st, fused, refs, c.name, wire, limit, spare)
				}
			}
		}
		// Valid inputs never need the scan path
		if strings.HasPrefix(c.name, "generated") {
			if _, err := fused.strict.decode(nil, c.wire, 0); err != nil {
				t.Fatalf("%s: valid stream fell back", c.name)
			}
		}
	}
	t.Logf("%d comparisons, %d one-pass accepts, %d rejections named in one pass, %d valid inputs via scan path", st.cases, st.accepted, st.direct, st.fallbackValid)
}

func TestStrictInflateCraftedOutcomes(t *testing.T) {
	want := map[string]bool{
		"fixed_overlap": true, "fixed_dist_beyond_output": false, "fixed_dist_exact_output": true,
		"fixed_long_runs": true, "fixed_far_dist": true, "fixed_length_286": false, "fixed_dist_30": false,
		"final_nonzero_padding": false, "stream_history_carry": true, "stream_history_short": false,
		"final_stream_no_flush": false, "dynamic_two_symbols": true, "dynamic_incomplete_literal": false,
		"dynamic_single_distance": true, "dynamic_single_distance_unused_bit": false,
		"dynamic_incomplete_unused_distance": false, "dynamic_empty_distance": true,
		"dynamic_hdist_29": true, "dynamic_hdist_30": false, "dynamic_hdist_31": false,
		"dynamic_hlit_29": true, "dynamic_hlit_30": false, "dynamic_hlit_31": false,
		"dynamic_degenerate_code_lengths": false, "stored_into_tail": false, "stored_bad_nlen": false,
		"stored_exact": true, "stored_final_then_flush": true, "reserved_type": false,
	}
	for _, c := range strictCrafted() {
		got, err := Decompress(nil, c.wire, 0)
		if (err == nil) != want[c.name] {
			t.Errorf("%s: got %d bytes, err=%v, want valid=%t", c.name, len(got), err, want[c.name])
		}
		if err == nil && len(got) != c.plain {
			t.Errorf("%s: got %d bytes, want %d", c.name, len(got), c.plain)
		}
	}
}

func FuzzStrictInflate(f *testing.F) {
	for _, c := range strictCrafted() {
		f.Add(c.wire, uint16(c.plain))
	}
	for _, c := range strictSaved() {
		f.Add(c.wire, uint16(64))
	}
	fused, refs := strictReaders()
	f.Fuzz(func(t *testing.T, wire []byte, limit uint16) {
		var st strictStats
		strictCompare(t, &st, fused, refs, "fuzz", wire, int(limit), 0)
		strictCompare(t, &st, fused, refs, "fuzz", wire, int(limit), int(limit))
	})
}

func TestStrictInflateGrowthBoundedByLimit(t *testing.T) {
	bomb := &strictBits{}
	bomb.put(0, 1)
	bomb.put(1, 2)
	bomb.fixedLit('a')
	for range 4096 {
		bomb.fixedMatch(258, 1)
	}
	bomb.fixedLit(256)
	wire := bomb.flushHeader()
	const limit = 64 << 10
	// Doubling to the limit allocates under twice the ceiling in total
	r := NewReader()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 20 {
		if _, err := r.Decompress(nil, wire, limit); err != ErrTooLarge {
			t.Fatalf("bomb: err=%v", err)
		}
	}
	runtime.ReadMemStats(&after)
	if n := (after.TotalAlloc - before.TotalAlloc) / 20; n > 2*(limit+1)+4096 {
		t.Fatalf("bomb: %d bytes allocated per message at limit %d", n, limit)
	}
}

// strictMixed returns compress/flate messages of mixed sizes in a fixed order
func strictMixed() [][]byte {
	rng := rand.New(rand.NewSource(17))
	var out [][]byte
	for _, n := range []int{100, 70000, 4096, 1 << 20, 10, 300000, 65536, 0, 2 << 20, 1000} {
		const alphabet = "{\"id\":1,[ab] \n"
		plain := make([]byte, n)
		for i := range plain {
			plain[i] = alphabet[rng.Intn(len(alphabet))]
			if rng.Intn(8) == 0 {
				plain[i] = byte(rng.Intn(256))
			}
		}
		var wire bytes.Buffer
		w, _ := flate.NewWriter(&wire, 1)
		_, _ = w.Write(plain)
		_ = w.Flush()
		out = append(out, wire.Bytes()[:wire.Len()-4])
	}
	return out
}

// Each message starts from nil or from the previous output, as the Conn and
// parser seed dst, so growth paths run with the history of earlier sizes
func TestStrictInflateMixedSizes(t *testing.T) {
	msgs := strictMixed()
	for _, f := range strictBackends {
		got, want := newReader(), &Reader{inflater: inflater{fr: f()}}
		var gd, wd []byte
		for round := range 2 {
			for i, wire := range msgs {
				if round == 0 {
					gd, wd = nil, nil
				}
				g, gerr := got.Decompress(gd[:0], wire, 4<<20)
				w, werr := want.inflateScanned(wd[:0], wire, nil, 4<<20)
				if gerr != nil || werr != nil || !bytes.Equal(g, w) || cap(g) != cap(w) {
					t.Fatalf("%T round%d msg%d: got (%d,cap%d,%v), scan path (%d,cap%d,%v)", f, round, i, len(g), cap(g), gerr, len(w), cap(w), werr)
				}
				gd, wd = g, w
			}
		}
	}
}

// strictBomb returns fixed-code streams of n bytes each, all but the last
// with BFINAL set, then the stripped flush header
func strictBomb(sizes ...int) []byte {
	return strictBombEnd(0, sizes...)
}

// strictBombEnd is strictBomb ending with the 3-bit block header end
func strictBombEnd(end uint64, sizes ...int) []byte {
	b := &strictBits{}
	for i, n := range sizes {
		if i < len(sizes)-1 {
			b.put(1, 1)
		} else {
			b.put(0, 1)
		}
		b.put(1, 2)
		b.fixedLit('a')
		left := n - 1
		for ; left >= 258; left -= 258 {
			b.fixedMatch(258, 1)
		}
		for ; left > 0; left-- {
			b.fixedLit('a')
		}
		b.fixedLit(256)
		if i < len(sizes)-1 {
			b.bytes()
		}
	}
	b.put(end, 3)
	return b.bytes()
}

// strictAllocPer returns bytes allocated per call of f
func strictAllocPer(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 10 {
		f()
	}
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) / 10
}

// A message whose remaining input, at the ratio so far, would pass twice the
// remaining limit scans the rest of its stream before growing past aheadMin.
// It reports the scan path's error without allocating to the limit.
func TestStrictInflateLookahead(t *testing.T) {
	const limit = 1 << 20
	// Trailing junk after a reserved block makes the projection pass the limit
	reserved := append(strictBombEnd(6, limit/2), make([]byte, 64<<10)...)
	cases := []struct {
		name     string
		wire     []byte
		limit    int
		direct   bool
		maxAlloc uint64
	}{
		{"bomb_far_over_limit", strictBomb(16 * limit), limit, true, 256 << 10},
		{"bomb_just_over_limit", strictBomb(limit + 1), limit, true, 2*limit + 64<<10},
		{"bomb_at_limit", strictBomb(limit), limit, true, 2*limit + 64<<10},
		{"bomb_no_limit", strictBomb(limit), 0, true, 2*limit + 64<<10},
		{"reserved_block_then_junk", reserved, limit, true, 256 << 10},
		{"over_limit_in_later_stream", strictBomb(limit/2, limit), limit, true, 4 * limit},
		{"multistream_bomb", strictBomb(64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 64<<10, 1), limit, true, 4 * limit},
	}
	r := NewReader()
	for _, c := range cases {
		want, werr := r.inflateScanned(nil, c.wire, nil, c.limit)
		got, gerr := r.Decompress(nil, c.wire, c.limit)
		if fmt.Sprintf("%T:%v", gerr, gerr) != fmt.Sprintf("%T:%v", werr, werr) || !bytes.Equal(got, want) || (werr == nil && cap(got) != cap(want)) {
			t.Fatalf("%s: got (%d,cap%d,%v), scan path (%d,cap%d,%v)", c.name, len(got), cap(got), gerr, len(want), cap(want), werr)
		}
		_, derr := r.strict.decode(nil, c.wire, c.limit)
		if (derr != errRescan) != c.direct {
			t.Errorf("%s: one pass returned %v", c.name, derr)
		}
		if n := strictAllocPer(func() { _, _ = r.Decompress(nil, c.wire, c.limit) }); n > c.maxAlloc {
			t.Errorf("%s: %d bytes allocated per message, want at most %d", c.name, n, c.maxAlloc)
		}
	}
}

// Limits near MaxInt with a dst prefix must not wrap
func TestStrictInflateIntegerLimits(t *testing.T) {
	r := NewReader()
	for _, wire := range [][]byte{strictBomb(70000), strictCrafted()[0].wire} {
		for _, limit := range []int{math.MaxInt, math.MaxInt - 3, math.MaxInt - 6, math.MaxInt - 7} {
			for _, spare := range []int{0, 1, 600} {
				dst := append(make([]byte, 0, 7+spare), "prefix!"...)
				want, werr := r.inflateScanned(append([]byte(nil), dst...), wire, nil, limit)
				got, gerr := r.Decompress(dst, wire, limit)
				if gerr != nil || werr != nil || !bytes.Equal(got, want) {
					t.Fatalf("limit %d spare %d: got (%d,%v), scan path (%d,%v)", limit, spare, len(got), gerr, len(want), werr)
				}
			}
		}
	}
}

// A rejection the one-pass decoder cannot name is named from the failing
// block and stream, and must equal the scan path's error
func TestStrictInflateNamesStreamError(t *testing.T) {
	multi := strictMixed()[5] // 300000 bytes over several blocks
	var full bytes.Buffer
	fw, _ := flate.NewWriter(&full, 1)
	_, _ = fw.Write(make([]byte, 40000))
	_ = fw.Close()
	stream := full.Bytes()
	incomplete := &strictBits{}
	lit := make([]uint8, 257)
	lit[256] = 2
	lc, _ := incomplete.dynamicHeader(false, lit, nil, 0, 0)
	incomplete.code(lc[256], 2)
	cases := map[string][]byte{
		"truncated_last_block":        multi[:len(multi)-1],
		"bad_tail_after_blocks":       append(append([]byte(nil), multi...), 0x07),
		"incomplete_code_next_stream": append(append([]byte(nil), stream...), incomplete.flushHeader()...),
	}
	for _, c := range strictCrafted() {
		if c.name == "stream_history_short" {
			cases[c.name] = c.wire
		}
	}
	r := NewReader()
	for name, wire := range cases {
		for _, limit := range []int{0, 1 << 20} {
			_, derr := r.strict.decode(nil, wire, limit)
			r.strict.release()
			if derr != errRescan {
				t.Fatalf("%s: one pass named %v itself", name, derr)
			}
			want, werr := r.inflateScanned(nil, wire, nil, limit)
			got, gerr := r.Decompress(nil, wire, limit)
			if werr == nil || fmt.Sprintf("%T:%v", gerr, gerr) != fmt.Sprintf("%T:%v", werr, werr) || len(got) != len(want) {
				t.Fatalf("%s limit %d: got %v, scan path %v", name, limit, gerr, werr)
			}
		}
	}
	// Naming reuses the reader's buffers once they exist
	dst := make([]byte, 0, 1<<16)
	wire := cases["incomplete_code_next_stream"]
	if n := strictAllocPer(func() { _, _ = r.Decompress(dst, wire, 0) }); n > 64 {
		t.Errorf("named rejection allocated %d bytes per message", n)
	}
}
