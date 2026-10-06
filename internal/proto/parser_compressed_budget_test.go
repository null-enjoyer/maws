package proto

import (
	"bytes"
	"fmt"
	"testing"
)

func TestCompressedBufferCapacity(t *testing.T) {
	for _, limit := range []int{300, 700, 150 << 10, 300 << 10} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			p := NewParser(Config{IsServer: true, Deflate: true, CompressedReadLimit: int64(limit)})
			wire := wireFrame{fin: false, rsv1: true, opcode: opBinary, masked: true, payload: make([]byte, limit)}.encode()
			for len(wire) > 0 {
				n := min(len(wire), 333)
				if _, err := p.Parse(bytes.Clone(wire[:n]), &recSink{}); err != nil {
					t.Fatal(err)
				}
				if cap(p.compBuf) > limit {
					t.Fatalf("buffer capacity %d exceeds budget %d", cap(p.compBuf), limit)
				}
				wire = wire[n:]
			}
			if len(p.compBuf) != limit {
				t.Fatalf("accumulated %d bytes, want %d", len(p.compBuf), limit)
			}
			p.releaseCompRef()
		})
	}
}
