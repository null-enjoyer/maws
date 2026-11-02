package maws

import "testing"

// FuzzDifferentialPullVsPush bounds wire input and both compressed-message limits
func FuzzDifferentialPullVsPush(f *testing.F) {
	for _, seed := range differentialVectors(f) {
		for _, chunk := range []uint8{0, 6, 63} {
			f.Add(seed.frames, seed.deflate, chunk)
		}
	}
	f.Add([]byte{}, false, uint8(0))
	f.Add([]byte{0x81}, false, uint8(1))
	f.Fuzz(func(t *testing.T, wire []byte, deflate bool, chunk uint8) {
		if len(wire) > diffCompressedReadLimit {
			t.Skip()
		}
		pull := runBlocking(wire, deflate)
		compareDiff(t, pull, runBlockingWriteTo(wire, deflate))
		compareDiff(t, pull, runProto(wire, deflate))
		split := func(b []byte) [][]byte {
			size := 1 + int(chunk)%64
			chunks := make([][]byte, 0, (len(b)+size-1)/size)
			for len(b) > 0 {
				n := min(size, len(b))
				chunks = append(chunks, b[:n])
				b = b[n:]
			}
			return chunks
		}
		compareDiff(t, pull, runProtoChunked(wire, deflate, split))
	})
}
