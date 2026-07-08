package proto

import (
	"strconv"
	"testing"
)

// benchNopSink discards messages to keep sink cost out of parser benchmarks.
type benchNopSink struct{}

func (benchNopSink) Message(MessageType, []byte) error { return nil }
func (benchNopSink) Control(Opcode, []byte) error      { return nil }

func benchPayload(size int) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(i * 7)
	}
	return p
}

// benchStream repeats one message's frames count times, modeling a kernel read
// that delivered many messages in one buffer.
func benchStream(count int, frames ...wireFrame) []byte {
	var one []byte
	for _, f := range frames {
		one = append(one, f.encode()...)
	}
	out := make([]byte, 0, count*len(one))
	for i := 0; i < count; i++ {
		out = append(out, one...)
	}
	return out
}

// runParseBench measures Parse over stream. Because unmasking is in place, each
// iteration re-copies the pristine stream into a work buffer, mirroring the
// engine reading fresh bytes from its shard buffer. payloadBytes drives MB/s.
func runParseBench(b *testing.B, stream []byte, payloadBytes int) {
	b.Helper()
	work := make([]byte, len(stream))
	p := NewParser(Config{IsServer: true, ReadLimit: 32 << 20})
	sink := benchNopSink{}
	b.SetBytes(int64(payloadBytes))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		copy(work, stream)
		if _, err := p.Parse(work, sink); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkParseSmallFrames streams back-to-back small frames (the zero-copy
// alias path): per-frame header decode plus in-place unmask.
func BenchmarkParseSmallFrames(b *testing.B) {
	for _, size := range []int{64, 512, 4096} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			const frames = 64
			stream := benchStream(frames, mc(true, opBinary, benchPayload(size)))
			runParseBench(b, stream, frames*size)
		})
	}
}

// BenchmarkParseFragmented streams one message split into 4 KiB continuation
// fragments (the copy-and-coalesce reassembly path).
func BenchmarkParseFragmented(b *testing.B) {
	for _, total := range []int{64 << 10, 256 << 10} {
		b.Run(strconv.Itoa(total>>10)+"KiB", func(b *testing.B) {
			const frag = 4 << 10
			payload := benchPayload(total)
			var frames []wireFrame
			for off := 0; off < total; off += frag {
				op := byte(opCont)
				if off == 0 {
					op = opBinary
				}
				frames = append(frames, mc(off+frag >= total, op, payload[off:off+frag]))
			}
			runParseBench(b, benchStream(1, frames...), total)
		})
	}
}

// BenchmarkParseSplitFrame delivers one frame in fixed-size chunks (aliasing
// disabled, so the whole payload coalesces). The small-chunk case trickles in
// below maskCopyThreshold; the large-chunk case streams a multi-MiB frame
// through 2 MiB reads, where the fused unmask pays off.
func BenchmarkParseSplitFrame(b *testing.B) {
	for _, bc := range []struct {
		name         string
		total, chunk int
	}{
		{"256KiB/32KiB", 256 << 10, 32 << 10},
		{"4MiB/1MiB", 4 << 20, 1 << 20},
	} {
		b.Run(bc.name, func(b *testing.B) {
			stream := benchStream(1, mc(true, opBinary, benchPayload(bc.total)))
			work := make([]byte, len(stream))
			p := NewParser(Config{IsServer: true, ReadLimit: 32 << 20})
			sink := benchNopSink{}
			b.SetBytes(int64(bc.total))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				copy(work, stream)
				for off := 0; off < len(work); {
					end := off + bc.chunk
					if end > len(work) {
						end = len(work)
					}
					n, err := p.Parse(work[off:end], sink)
					if err != nil {
						b.Fatal(err)
					}
					off += n
				}
			}
		})
	}
}

// BenchmarkParseSmallTextFrames is BenchmarkParseSmallFrames for text messages,
// adding the UTF-8 validation pass over an ASCII payload.
func BenchmarkParseSmallTextFrames(b *testing.B) {
	const size = 512
	const frames = 64
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	stream := benchStream(frames, mc(true, opText, payload))
	runParseBench(b, stream, frames*size)
}
