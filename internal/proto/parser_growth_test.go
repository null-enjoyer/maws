package proto

import (
	"bytes"
	"errors"
	"testing"
)

func TestMsgBufGrowthRespectsReadLimit(t *testing.T) {
	const (
		readLimit = 32 << 20
		frameSize = 17 << 20
	)

	p := NewParser(Config{IsServer: true, ReadLimit: readLimit})
	defer p.releaseMsgRefs()
	frame := mc(false, opBinary, bytes.Repeat([]byte{0x5a}, frameSize)).encode()
	parseChunks(t, p, frame, 1<<20, &recSink{})

	if !p.InMessage() {
		t.Fatal("non-final frame did not leave a message in flight")
	}
	if p.bigRef == nil {
		t.Fatal("large in-flight message did not own a big-pool buffer")
	}
	if got := cap(*p.bigRef); got > readLimit {
		t.Fatalf("in-flight buffer capacity = %d, want at most read limit %d", got, readLimit)
	}
}

func TestMsgBufGrowthNonPowerOfTwoLimitAndFinalPaths(t *testing.T) {
	const (
		readLimit   = 20 << 20
		messageSize = 17 << 20
	)
	payload := bytes.Repeat([]byte{0x39}, messageSize)

	for _, tc := range []struct {
		name   string
		stream []byte
	}{
		{name: "final frame", stream: mc(true, opBinary, payload).encode()},
		{name: "final continuation", stream: fragmentedData(payload, 2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewParser(Config{IsServer: true, ReadLimit: readLimit})
			var got []byte
			sink := sinkFunc{msg: func(_ MessageType, data []byte) error {
				if cap(data) > readLimit {
					t.Fatalf("delivered buffer capacity = %d, want at most read limit %d", cap(data), readLimit)
				}
				got = append(got, data...)
				return nil
			}}
			parseChunks(t, p, tc.stream, 1<<20, sink)
			if !bytes.Equal(got, payload) {
				t.Fatal("message payload changed during bounded growth")
			}
			if p.bigRef != nil || p.midRef != nil {
				t.Fatal("completed message retained ownership of a pooled buffer")
			}
		})
	}
}

func TestMsgBufGrowthNonPowerOfTwoLimitAcrossTiers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		readLimit int
		frameSize int
		chunkSize int
	}{
		{name: "tiny heap", readLimit: 300, frameSize: 250, chunkSize: 125},
		{name: "heap class", readLimit: 700, frameSize: 600, chunkSize: 300},
		{name: "mid floor", readLimit: 80 << 10, frameSize: 70 << 10, chunkSize: 35 << 10},
		{name: "mid class", readLimit: 200 << 10, frameSize: 150 << 10, chunkSize: 75 << 10},
		{name: "big class", readLimit: 20 << 20, frameSize: 17 << 20, chunkSize: 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewParser(Config{IsServer: true, ReadLimit: int64(tc.readLimit)})
			defer p.releaseMsgRefs()
			frame := mc(false, opBinary, bytes.Repeat([]byte{0x2a}, tc.frameSize)).encode()
			parseChunks(t, p, frame, tc.chunkSize, &recSink{})
			if got := msgBufCap(p); got > tc.readLimit {
				t.Fatalf("in-flight backing capacity = %d, want at most read limit %d", got, tc.readLimit)
			}
			if p.midRef != nil || p.bigRef != nil {
				t.Fatal("non-class backing allocation remained owned by a pool")
			}
		})
	}
}

func TestMsgBufGrowthAtLimitReuseAndOversize(t *testing.T) {
	const readLimit = (5 << 20) + 123
	p := NewParser(Config{IsServer: true, ReadLimit: readLimit})
	defer p.releaseMsgRefs()
	payload := bytes.Repeat([]byte{0x71}, readLimit)

	parseChunks(t, p, fragmentedData(payload, 3), 256<<10, &recSink{})
	if p.bigRef != nil || p.midRef != nil || len(p.msgBuf) != 0 {
		t.Fatal("completed at-limit message retained an active reassembly buffer")
	}
	if p.peakHint != len(payload) {
		t.Fatalf("peak hint = %d, want %d", p.peakHint, len(payload))
	}

	partial := mc(false, opBinary, payload[:3<<20]).encode()
	parseChunks(t, p, partial, 256<<10, &recSink{})
	if got := msgBufCap(p); got > readLimit {
		t.Fatalf("reused in-flight buffer capacity = %d, want at most read limit %d", got, readLimit)
	}

	q := NewParser(Config{IsServer: true, ReadLimit: readLimit})
	over := mc(true, opBinary, make([]byte, readLimit+1)).encode()
	_, err := q.Parse(over, &recSink{})
	var pe *ProtocolError
	if !errors.As(err, &pe) || pe.Status != StatusMessageTooBig {
		t.Fatalf("oversized message error = %v, want status %d", err, StatusMessageTooBig)
	}
}

func parseChunks(t *testing.T, p *Parser, stream []byte, chunkSize int, sink Sink) {
	t.Helper()
	for off := 0; off < len(stream); {
		end := off + chunkSize
		if end > len(stream) {
			end = len(stream)
		}
		n, err := p.Parse(stream[off:end], sink)
		if err != nil {
			t.Fatalf("Parse chunk at %d: %v", off, err)
		}
		if n != end-off {
			t.Fatalf("Parse chunk at %d consumed %d of %d bytes", off, n, end-off)
		}
		off = end
	}
}

func msgBufCap(p *Parser) int {
	if p.bigRef != nil {
		return cap(*p.bigRef)
	}
	if p.midRef != nil {
		return cap(*p.midRef)
	}
	return cap(p.msgBuf)
}
