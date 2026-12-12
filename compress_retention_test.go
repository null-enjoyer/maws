package maws

import (
	"io"
	"runtime"
	"runtime/debug"
	"testing"
)

// A drained compressed message leaves no deflate storage on the connection, and
// steady NextReader traffic reuses pooled buffers
func TestInflateStorageNotRetained(t *testing.T) {
	for _, corpus := range deflateCorpora {
		for _, size := range []int{1, 4 << 10, 32<<10 + 1, 64 << 10, 96 << 10, 256 << 10} {
			c := newDeflateReadEchoConn(compressedClientFrame(corpus.gen(size)))
			sink := make([]byte, 8<<10)
			read := func() {
				_, r, err := c.NextReader()
				if err != nil {
					t.Fatal(err)
				}
				for {
					if _, err := r.Read(sink); err == io.EOF {
						break
					} else if err != nil {
						t.Fatal(err)
					}
				}
			}
			read()
			read()
			if c.readInflated != nil || c.readInflatedRef != nil || c.readCompBuf != nil || c.readCompRef != nil {
				t.Fatalf("%s/%d: deflate storage retained after the message", corpus.name, size)
			}
			if raceEnabled {
				continue
			}
			if allocs := testing.AllocsPerRun(20, read); allocs > 1 {
				t.Errorf("%s/%d: %.1f allocs per message, want at most the reader handle", corpus.name, size, allocs)
			}
		}
	}
}

// Alternating sizes do not regrow the inflate output on every larger message
func TestInflateMixedSizesNoRegrowth(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation measurement is unreliable under -race")
	}
	var stream []byte
	sizes := []int{4 << 10, 40 << 10, 1 << 10, 64 << 10, 16 << 10}
	for _, n := range sizes {
		stream = append(stream, compressedClientFrame(makeCompressible(n))...)
	}
	c := newDeflateReadEchoConn(stream)
	buf := make([]byte, 0, 64<<10)
	pass := func() {
		for range sizes {
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(r, buf[:0]); err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, r); err != nil {
				t.Fatal(err)
			}
		}
	}
	pass()
	pass()
	if allocs := testing.AllocsPerRun(10, pass); allocs > float64(2*len(sizes)) {
		t.Errorf("%.1f allocs per pass of %d messages, want only reader handles", allocs, len(sizes))
	}
}

// A read limit between 64 KiB and MinMid keeps band-size inflate output off
// the mid pool, whose class would exceed the limit
func TestInflateBandRespectsReadLimit(t *testing.T) {
	c := newDeflateReadEchoConn(compressedClientFrame(makeCompressible(96 << 10)))
	c.SetReadLimit(100 << 10)
	for i := range 4 {
		_, r, err := c.NextReader()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if got := cap(c.readInflated); got > 100<<10+1 {
			t.Fatalf("msg %d: inflate output cap %d exceeds the 100 KiB limit", i, got)
		}
		if _, err := io.Copy(io.Discard, r); err != nil {
			t.Fatal(err)
		}
	}
}

// The compressed accumulator's capacity stays within a budget below its pooled
// class, as in the push parser: one heap allocation of at most the budget per
// message, besides the reader handle
func TestSmallCompressedLimitBoundsAccumulator(t *testing.T) {
	// Keep the warmed output pool on one P and prevent GC from clearing it
	if !raceEnabled {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
	}
	for _, tc := range []struct {
		size  int
		limit int64
	}{{33000, 40000}, {600, 1000}} {
		c := newDeflateReadEchoConn(compressedClientFrame(incompressible(tc.size)))
		c.SetCompressedReadLimit(tc.limit)
		sink := make([]byte, 8<<10)
		maxCap := 0
		read := func() {
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Read(sink[:1]); err != nil {
				t.Fatal(err)
			}
			maxCap = max(maxCap, cap(c.readCompBuf))
			for {
				if _, err := r.Read(sink); err == io.EOF {
					break
				} else if err != nil {
					t.Fatal(err)
				}
			}
		}
		read()
		read()
		if maxCap > int(tc.limit) {
			t.Fatalf("size %d limit %d: accumulator cap %d exceeds the budget", tc.size, tc.limit, maxCap)
		}
		if raceEnabled {
			continue
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		const n = 20
		for range n {
			read()
		}
		runtime.ReadMemStats(&after)
		allocs := float64(after.Mallocs-before.Mallocs) / n
		bytes := float64(after.TotalAlloc-before.TotalAlloc) / n
		if allocs > 2 || bytes > float64(tc.limit)*1.25+256 {
			t.Errorf("size %d limit %d: %.1f allocs, %.0f B per message, want at most 2 and the budget (plus Go size-class rounding)", tc.size, tc.limit, allocs, bytes)
		}
	}
}
