package maws

import (
	"bufio"
	"math/rand"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/null-enjoyer/maws/internal/pmd"
)

// jsonish returns a corpus that deflates to about a third of its size (bench json corpus shape)
func jsonish(size int) []byte {
	r := rand.New(rand.NewSource(1))
	const hexdig = "0123456789abcdef"
	out := make([]byte, 0, size+256)
	hex := func(n int) {
		for i := 0; i < n; i++ {
			out = append(out, hexdig[r.Intn(16)])
		}
	}
	for len(out) < size {
		out = append(out, `{"ts":"2026-07-14T04:57:50Z","level":"info","svc":"edge","id":"`...)
		hex(64)
		out = append(out, `","trace":"`...)
		hex(64)
		out = append(out, `","msg":"request completed","dur_ms":`...)
		out = append(out, byte('0'+r.Intn(10)), byte('0'+r.Intn(10)), byte('0'+r.Intn(10)))
		out = append(out, "}\n"...)
	}
	return out[:size]
}

var deflateCorpora = []struct {
	name string
	gen  func(int) []byte
}{
	{"json", jsonish},
	{"random", incompressible},
}

// newDeflateReadEchoConn builds a server Conn whose transport replays frameStream forever
func newDeflateReadEchoConn(frameStream []byte) *Conn {
	lr := &loopReader{data: frameStream}
	return newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    true,
	})
}

// TestDeflateCorpusRatios reports each corpus's compressed size, which sets which side of compressedPeakBufThreshold the read accumulator lands on
func TestDeflateCorpusRatios(t *testing.T) {
	for _, size := range []int{64 << 10, 1 << 20} {
		for _, c := range deflateCorpora {
			body, err := pmd.Compress(nil, c.gen(size), defaultCompressionLevel)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%s/%d: compressed=%d ratio=%.2f retained=%v",
				c.name, size, len(body), float64(size)/float64(len(body)),
				len(body) <= compressedPeakBufThreshold)
		}
	}
}

// TestConnDeflateReadBytesPerOp pins the bytes the pull-mode read path allocates per compressed message: both deflate buffers are presized and pooled, so anything past the caller-owned buffer means one regrew from scratch
func TestConnDeflateReadBytesPerOp(t *testing.T) {
	if raceEnabled {
		t.Skip("bytes/op measurement is unreliable under -race (codec pool churn)")
	}
	old := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(old)
	for _, size := range []int{64 << 10, 1 << 20} {
		for _, c := range deflateCorpora {
			// The returned message buffer, plus slack for the codec and framing
			maxBytesPerOp := float64(size) + float64(size)/8 + 8<<10
			conn := newDeflateReadEchoConn(compressedClientFrame(c.gen(size)))
			step := func() {
				_, data, err := conn.ReadMessage()
				if err != nil {
					t.Fatalf("%s/%d: read: %v", c.name, size, err)
				}
				if err := conn.WriteMessage(Binary, data); err != nil {
					t.Fatalf("%s/%d: write: %v", c.name, size, err)
				}
			}
			for i := 0; i < 16; i++ {
				step()
			}
			const N = 200
			var a, b runtime.MemStats
			runtime.ReadMemStats(&a)
			for i := 0; i < N; i++ {
				step()
			}
			runtime.ReadMemStats(&b)
			got := float64(b.TotalAlloc-a.TotalAlloc) / N
			t.Logf("%s/%d: %.0f bytes/op", c.name, size, got)
			if got > maxBytesPerOp {
				t.Errorf("%s/%d: %.0f bytes/op exceeds %.0f - a deflate read buffer is being regrown per message, not reused",
					c.name, size, got, maxBytesPerOp)
			}
		}
	}
}

// TestConnDeflateReadIntoBytesPerOp pins ReadMessageInto with a reused caller
// buffer to a small constant of bytes per compressed message: once the deflate
// buffers and the caller buffer are warm nothing may grow with the payload
func TestConnDeflateReadIntoBytesPerOp(t *testing.T) {
	if raceEnabled {
		t.Skip("bytes/op measurement is unreliable under -race (codec pool churn)")
	}
	old := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(old)
	for _, size := range []int{64 << 10, 1 << 20} {
		for _, c := range deflateCorpora {
			conn := newDeflateReadEchoConn(compressedClientFrame(c.gen(size)))
			buf := make([]byte, 0, size+1)
			step := func() {
				_, data, err := conn.ReadMessageInto(buf)
				if err != nil {
					t.Fatalf("%s/%d: read: %v", c.name, size, err)
				}
				if len(data) != size {
					t.Fatalf("%s/%d: len = %d, want %d", c.name, size, len(data), size)
				}
				buf = data
			}
			for i := 0; i < 16; i++ {
				step()
			}
			const N = 200
			var a, b runtime.MemStats
			runtime.ReadMemStats(&a)
			for i := 0; i < N; i++ {
				step()
			}
			runtime.ReadMemStats(&b)
			got := float64(b.TotalAlloc-a.TotalAlloc) / N
			t.Logf("%s/%d: %.0f bytes/op", c.name, size, got)
			// Codec and framing slack only - the payload buffer itself is reused,
			// so anything near size means the caller buffer stopped being honored
			maxBytesPerOp := float64(size)/32 + 8<<10
			if got > maxBytesPerOp {
				t.Errorf("%s/%d: %.0f bytes/op exceeds %.0f - the reused-buffer read path allocates per message",
					c.name, size, got, maxBytesPerOp)
			}
		}
	}
}

// BenchmarkConnDeflateEcho drives ReadMessage plus WriteMessage with permessage-deflate on
func BenchmarkConnDeflateEcho(b *testing.B) {
	for _, size := range []int{64 << 10, 1 << 20} {
		for _, c := range deflateCorpora {
			b.Run(c.name+"/"+itoa(size), func(b *testing.B) {
				conn := newDeflateReadEchoConn(compressedClientFrame(c.gen(size)))
				b.SetBytes(int64(size))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, data, err := conn.ReadMessage()
					if err != nil {
						b.Fatal(err)
					}
					if err := conn.WriteMessage(Binary, data); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
