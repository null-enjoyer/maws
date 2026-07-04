package proto

import (
	"strconv"
	"testing"
)

// benchNopSink discards messages and control frames; it keeps the sink cost out
// of parser benchmarks.
type benchNopSink struct{}

func (benchNopSink) Message(MessageType, []byte) error { return nil }
func (benchNopSink) Control(Opcode, []byte) error      { return nil }

// benchPayload returns a deterministic binary payload of the given size.
func benchPayload(size int) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(i * 7)
	}
	return p
}

// benchStream repeats the encoded frames of one message count times, modeling a
// kernel read that delivered many messages in a single buffer.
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

// runParseBench measures Parse over stream. The parser unmasks aliased payloads
// in place, so each iteration re-copies the pristine stream into a work buffer
// first - mirroring the engine model where every parse reads freshly delivered
// bytes from the shard read buffer. payloadBytes is the application payload per
// stream, used for the MB/s rate.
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

// BenchmarkParseSmallFrames streams back-to-back complete small frames (the
// zero-copy alias path): per-frame header decode overhead dominates alongside
// the in-place unmask.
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

// BenchmarkParseSplitFrame delivers a single frame in fixed-size chunks (a
// frame straddling reads: the alias path is disabled, so the whole payload
// takes the coalesce path). The small-chunk case models a frame trickling in
// below the maskCopyThreshold; the large-chunk case models a multi-MiB frame
// streaming through 2 MiB shard reads, where the fused unmask pays off.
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
