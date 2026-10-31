package pmd

import (
	"bytes"
	"compress/flate"
	"encoding/hex"
	"testing"
)

func TestDecompressRejectsTruncatedBlocks(t *testing.T) {
	cases := map[string][]byte{
		"stored_ten_bytes":           {0, 10, 0, 245, 255, 'A'},
		"stored_consumes_tail":       {0, 5, 0, 250, 255, 'A'},
		"final_stored_consumes_tail": {1, 5, 0, 250, 255, 'A'},
		"missing_flush_header":       {0, 1, 0, 254, 255, 'A'},
		"missing_fixed_end":          {0xf2, 0x48, 0xcd, 0xc9},
		"final_without_flush_header": {0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00},
		"garbage_after_final":        {0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0xff},
		"empty_wire":                 {},
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			for _, capacity := range []int{0, 4, 512} {
				for _, reader := range []interface {
					Decompress([]byte, []byte, int) ([]byte, error)
				}{NewReader(), NewTakeoverReader()} {
					dst := make([]byte, 4, 4+capacity)
					copy(dst, "keep")
					got, err := reader.Decompress(dst, body, 1024)
					if err == nil || string(got) != "keep" {
						t.Fatalf("%T cap=%d: got %x, err=%v", reader, capacity, got, err)
					}
				}
			}
		})
	}
}

func TestDecompressFinalBlocksKeepDictionary(t *testing.T) {
	first := bytes.Repeat([]byte("cross-block dictionary "), 300)
	second := append([]byte(nil), first...)
	var wire bytes.Buffer
	w, err := flate.NewWriter(&wire, flate.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write(first); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = flate.NewWriterDict(&wire, flate.BestCompression, first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write(second); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	// Complete streams need a stripped empty stored block at the message boundary
	body := append(wire.Bytes(), 0)
	storedFinal, err := hex.DecodeString("ecc8b10980400c00c0557e0187d2d83c8a81c4c6ed9de3e1da8bcaeeedb833ae71ce78673e7b7d03638c31c618638c31c618638c31c618e365f80f0000ffffecc8310d00000080a0feadcde1c60bc618638c31c618638c31c618638c31c6772e")
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte(nil), first...), second...)
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"complete_streams", body},
		{"final_stored_block", storedFinal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, reader := range []interface {
				Decompress([]byte, []byte, int) ([]byte, error)
			}{NewReader(), NewTakeoverReader()} {
				got, err := reader.Decompress(nil, tc.body, len(want))
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%T: got %d bytes, err=%v", reader, len(got), err)
				}
				if got, err := reader.Decompress(nil, tc.body, len(want)-1); err != ErrTooLarge || len(got) != 0 {
					t.Fatalf("%T over limit: got %d bytes, err=%v", reader, len(got), err)
				}
			}
		})
	}
}

func TestDecompressRFC7692Boundaries(t *testing.T) {
	cases := []struct {
		name, wire, want string
	}{
		{"empty", "00", ""},
		{"empty_final", "01", ""},
		{"fixed", "f248cdc9c90700", "Hello"},
		{"stored", "000500faff48656c6c6f00", "Hello"},
		{"final_fixed", "f348cdc9c9070000", "Hello"},
		{"two_blocks", "f24805000000ffffcac9c90700", "Hello"},
		{"two_final_blocks", "f348cdc9c90700f348cdc9c9070000", "HelloHello"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := hex.DecodeString(tc.wire)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Decompress(nil, body, 1024)
			if err != nil || string(got) != tc.want {
				t.Fatalf("got %q, err=%v, want %q", got, err, tc.want)
			}
		})
	}
}

func TestDecompressDynamicAndFrequentFlushes(t *testing.T) {
	for _, level := range []int{flate.NoCompression, flate.HuffmanOnly, flate.BestSpeed, flate.DefaultCompression, flate.BestCompression} {
		var wire bytes.Buffer
		w, err := flate.NewWriter(&wire, level)
		if err != nil {
			t.Fatal(err)
		}
		var want []byte
		for i := range 128 {
			part := bytes.Repeat([]byte{byte(i)}, i+1)
			want = append(want, part...)
			_, _ = w.Write(part)
			_ = w.Flush()
		}
		body := wire.Bytes()[:wire.Len()-4]
		got, err := Decompress(nil, body, len(want))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("level=%d: got %d bytes, err=%v", level, len(got), err)
		}
		_ = w.Close()
	}
}

func TestDecompressLongHuffmanCodes(t *testing.T) {
	// Complete canonical tree with literal widths 1..15 and a 15-bit end code
	for _, encoded := range []string{
		"04e00190244992244922b1a87964f5ec3d0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003c6af7bedfdfbffffef77fffeffffbfffdff01",
		"05e00190244992244922b1a87964f5ec3d0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000003c6af7bedfdfbffffef77fffeffffbfffdff0100",
	} {
		body, err := hex.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		want := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
		got, err := Decompress(nil, body, len(want))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("got %x, err=%v", got, err)
		}
	}
}

func FuzzDecompressBoundary(f *testing.F) {
	for _, wire := range [][]byte{
		{0},
		{0, 10, 0, 245, 255, 'A'},
		{0, 5, 0, 250, 255, 'A'},
		{0xf2, 0x48, 0xcd, 0xc9, 0xc9, 7, 0},
	} {
		f.Add(wire)
	}
	f.Fuzz(func(t *testing.T, wire []byte) {
		out, err := Decompress(nil, wire, 128)
		if len(out) > 128 || (err != nil && len(out) != 0) {
			t.Fatalf("got %d bytes, err=%v", len(out), err)
		}
	})
}

func TestBoundaryPrefetchPreservesFinalBlockOffsets(t *testing.T) {
	wire, err := hex.DecodeString("f348cdc9c90700f348cdc9c9070000")
	if err != nil {
		t.Fatal(err)
	}
	scan := deflateBoundary{src: wire, limit: 10}
	for _, want := range []struct {
		end, decoded int
		done         bool
	}{
		{7, 5, false}, {14, 10, false}, {15, 10, true},
	} {
		end, done, err := scan.stream()
		if err != nil || end != want.end || done != want.done || scan.decoded != want.decoded {
			t.Fatalf("boundary=(%d,%t,%v) decoded=%d want=%+v", end, done, err, scan.decoded, want)
		}
	}
}

func TestBoundaryTruncatedDynamicTablePreservesCorruptError(t *testing.T) {
	wire, err := hex.DecodeString("04c05b92ab201006e0f759c5d4ffdca90205d1de0da33d89f1d206508f49")
	if err != nil {
		t.Fatal(err)
	}
	scan := deflateBoundary{src: wire, limit: 513}
	_, _, err = scan.stream()
	if err != flate.CorruptInputError(30) {
		t.Fatalf("truncated dynamic table: %v", err)
	}
}

func TestBoundaryBufferedLookupPreservesBits(t *testing.T) {
	var longCodes boundaryCodes
	var lengths [257]uint8
	for i := range 15 {
		lengths[i] = uint8(i + 1)
	}
	lengths[256] = 15
	if !longCodes.init(lengths[:]) {
		t.Fatal("invalid test tree")
	}
	for _, codes := range []*boundaryCodes{&fixedLiteralCodes, &fixedDistanceCodes, &longCodes} {
		for available := uint(0); available <= 40; available++ {
			for prefix := uint64(0); prefix < 512; prefix++ {
				before := deflateBoundary{bits: 0xa39b156800 | prefix, nbits: available}
				fast, reference := before, before
				got := codes.readBuffered(&fast)
				if got < 0 {
					if fast.bits != before.bits || fast.nbits != before.nbits || fast.err != nil {
						t.Fatalf("fallback mutated state: bits=%d available=%d", prefix, available)
					}
					continue
				}
				want := codes.read(&reference)
				if got != want || fast.bits != reference.bits || fast.nbits != reference.nbits || reference.err != nil {
					t.Fatalf("bits=%d available=%d: got=%d want=%d", prefix, available, got, want)
				}
			}
		}
	}
}
