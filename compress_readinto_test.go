package maws

import (
	"bytes"
	"testing"
)

func TestCompressedReadIntoExactCapacity(t *testing.T) {
	for _, corpus := range deflateCorpora {
		body := corpus.gen(64 << 10)
		c := newDeflateReadEchoConn(compressedClientFrame(body))
		buf := make([]byte, len(body))
		for range 3 {
			_, data, err := c.ReadMessageInto(buf)
			if err != nil || !bytes.Equal(data, body) {
				t.Fatalf("%s: payload or error: %v", corpus.name, err)
			}
			if backingPtr(data) != backingPtr(buf) {
				t.Fatalf("%s: replaced sufficient caller storage", corpus.name)
			}
			if c.readInflatedRef != nil || len(c.readInflated) != 0 {
				t.Fatal("whole-message read retained inflated storage")
			}
		}
	}
}

func BenchmarkConnDeflateReadInto(b *testing.B) {
	for _, size := range []int{64 << 10, 1 << 20} {
		for _, corpus := range deflateCorpora {
			b.Run(corpus.name+"/"+itoa(size), func(b *testing.B) {
				c := newDeflateReadEchoConn(compressedClientFrame(corpus.gen(size)))
				buf := make([]byte, 0, size+1)
				b.SetBytes(int64(size))
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					_, data, err := c.ReadMessageInto(buf)
					if err != nil {
						b.Fatal(err)
					}
					buf = data
				}
			})
		}
	}
}
