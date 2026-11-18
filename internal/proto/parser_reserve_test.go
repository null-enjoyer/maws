package proto

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestBorrowedFrameDoesNotReserve(t *testing.T) {
	for _, size := range []int{4, 126, 1024, 16 << 10, 64 << 10} {
		for _, masked := range []bool{false, true} {
			for _, opcode := range []byte{opBinary, opText} {
				body := bytes.Repeat([]byte("a"), size)
				encoded := (wireFrame{fin: true, opcode: opcode, payload: body, masked: masked}).encode()
				headerLen := len(encoded) - len(body)
				for split := 0; split <= headerLen; split++ {
					t.Run(fmt.Sprintf("size=%d/masked=%t/op=%d/split=%d", size, masked, opcode, split), func(t *testing.T) {
						in := bytes.Clone(encoded)
						p := NewParser(Config{IsServer: masked})
						defer p.Close()
						calls := 0
						sink := sinkFunc{msg: func(_ MessageType, data []byte) error {
							calls++
							if !bytes.Equal(data, body) || &data[0] != &in[headerLen] {
								t.Fatal("complete body was not borrowed with the original content")
							}
							return nil
						}}
						if n, err := p.Parse(in[:split], sink); n != split || err != nil {
							t.Fatalf("header prefix: consumed %d, error %v", n, err)
						}
						if p.msgBuf != nil {
							t.Fatal("header prefix reserved a message buffer")
						}
						if n, err := p.Parse(in[split:], sink); n != len(in)-split || err != nil {
							t.Fatalf("remainder: consumed %d, error %v", n, err)
						}
						if calls != 1 || p.InMessage() || p.msgBuf != nil || p.midRef != nil || p.bigRef != nil {
							t.Fatal("completed borrowed frame retained message state or storage")
						}
					})
				}
			}
		}
	}
}

func TestPartialFrameReservesOnce(t *testing.T) {
	for _, size := range []int{4, 1024, 16 << 10, 64 << 10} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			body := bytes.Repeat([]byte("a"), size)
			stream := mc(true, opText, body).encode()
			headerLen := len(stream) - size
			p := NewParser(srv)
			defer p.Close()
			sink := &recSink{}
			parseChunks(t, p, stream[:headerLen], 1, sink)
			if p.msgBuf != nil || !p.canAlias {
				t.Fatal("header-only reads reserved storage or disabled borrowing")
			}
			parseChunks(t, p, stream[headerLen:headerLen+1], 1, sink)
			if len(p.msgBuf) != 1 || cap(p.msgBuf) != size || p.canAlias {
				t.Fatalf("first partial body: len=%d cap=%d alias=%t", len(p.msgBuf), cap(p.msgBuf), p.canAlias)
			}
			backing := &p.msgBuf[0]
			parseChunks(t, p, stream[headerLen+1:], 37, sink)
			if len(sink.events) != 1 || !bytes.Equal(sink.events[0].data, body) {
				t.Fatal("split masked text did not arrive intact")
			}
			if cap(p.msgBuf) != size || &p.msgBuf[:1][0] != backing {
				t.Fatal("partial-body storage grew or was replaced")
			}
			stream = mc(true, opText, body).encode()
			parseChunks(t, p, stream, 37, sink)
			if len(sink.events) != 2 || !bytes.Equal(sink.events[1].data, body) || &p.msgBuf[:1][0] != backing {
				t.Fatal("warm split frame did not reuse its backing intact")
			}
		})
	}
}

func TestPartialFrameReserveThreshold(t *testing.T) {
	stream := mc(true, opBinary, make([]byte, presizeCap+1)).encode()
	headerLen := len(stream) - presizeCap - 1
	p := NewParser(srv)
	defer p.Close()
	parseChunks(t, p, stream[:headerLen], 1, benchNopSink{})
	if p.msgBuf != nil {
		t.Fatal("large header reserved a body buffer")
	}
	parseChunks(t, p, stream[headerLen:headerLen+1], 1, benchNopSink{})
	if cap(p.msgBuf) != 512 {
		t.Fatalf("first byte above presize cap reserved %d bytes, want ordinary 512-byte growth", cap(p.msgBuf))
	}
}

func TestBorrowedFrameDoesNotGrowRetainedBuffer(t *testing.T) {
	p := NewParser(srv)
	defer p.Close()
	parseChunks(t, p, mc(true, opBinary, []byte("seed")).encode(), 1, benchNopSink{})
	backing := &p.msgBuf[:1][0]
	for _, headerOnly := range []bool{false, true} {
		body := bytes.Repeat([]byte("a"), 16<<10)
		stream := mc(true, opBinary, body).encode()
		headerLen := len(stream) - len(body)
		if headerOnly {
			parseChunks(t, p, stream[:headerLen], 1, benchNopSink{})
			stream = stream[headerLen:]
		}
		sink := sinkFunc{msg: func(_ MessageType, data []byte) error {
			if !bytes.Equal(data, body) || &data[0] != &stream[len(stream)-len(body)] {
				t.Fatal("larger complete body was not borrowed intact")
			}
			return nil
		}}
		parseChunks(t, p, stream, len(stream), sink)
		if cap(p.msgBuf) != 4 || &p.msgBuf[:1][0] != backing {
			t.Fatal("borrowed message grew the retained partial-frame buffer")
		}
	}
}

func TestFrameReserveColdAndWarmAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("AllocsPerRun is unreliable under -race")
	}
	for _, size := range []int{4, 1024, 16 << 10, 64 << 10} {
		for _, delivery := range []string{"whole", "header", "partial"} {
			t.Run(fmt.Sprintf("%d/%s", size, delivery), func(t *testing.T) {
				stream := mc(true, opBinary, make([]byte, size)).encode()
				work := make([]byte, len(stream))
				headerLen := len(stream) - size
				p := NewParser(srv)
				defer p.Close()
				parse := func() {
					copy(work, stream)
					if delivery != "whole" {
						split := headerLen
						if delivery == "partial" {
							split++
						}
						if _, err := p.Parse(work[:split], benchNopSink{}); err != nil {
							panic(err)
						}
						if _, err := p.Parse(work[split:], benchNopSink{}); err != nil {
							panic(err)
						}
					} else if _, err := p.Parse(work, benchNopSink{}); err != nil {
						panic(err)
					}
				}
				cold := testing.AllocsPerRun(100, func() {
					p.msgBuf = nil
					parse()
				})
				want := float64(0)
				if delivery == "partial" {
					want = 1
				}
				if cold != want {
					t.Fatalf("cold backing allocations = %.2f, want %.0f", cold, want)
				}
				if warm := testing.AllocsPerRun(100, parse); warm != 0 {
					t.Fatalf("warm backing allocations = %.2f, want 0", warm)
				}
			})
		}
	}
}

func TestBorrowedFrameErrorsDoNotReserve(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    []byte
		limit   int64
		sinkErr error
		status  Status
	}{
		{name: "invalid UTF-8", body: []byte{0xff}, status: StatusInvalidPayload},
		{name: "incomplete UTF-8", body: []byte{0xe2}, status: StatusInvalidPayload},
		{name: "read limit", body: []byte("abcd"), limit: 3, status: StatusMessageTooBig},
		{name: "sink error", body: []byte("abcd"), sinkErr: errSinkBoom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewParser(Config{IsServer: true, ReadLimit: tc.limit})
			defer p.Close()
			stream := mc(true, opText, tc.body).encode()
			headerLen := len(stream) - len(tc.body)
			calls := 0
			sink := sinkFunc{msg: func(_ MessageType, _ []byte) error {
				calls++
				return tc.sinkErr
			}}
			n, err := p.Parse(stream[:headerLen], sink)
			if n != headerLen {
				t.Fatalf("header consumed %d, want %d", n, headerLen)
			}
			if tc.limit == 0 {
				if err != nil {
					t.Fatal(err)
				}
				n, err = p.Parse(stream[headerLen:], sink)
				if n != len(tc.body) {
					t.Fatalf("body consumed %d, want %d", n, len(tc.body))
				}
			}
			if tc.sinkErr != nil {
				if err != tc.sinkErr || calls != 1 {
					t.Fatalf("sink calls=%d, error=%v", calls, err)
				}
			} else {
				var pe *ProtocolError
				if !errors.As(err, &pe) || pe.Status != tc.status || calls != 0 {
					t.Fatalf("protocol error=%v, calls=%d", err, calls)
				}
			}
			if p.msgBuf != nil {
				t.Fatal("failed borrowed frame reserved storage")
			}
			if n, again := p.Parse(stream, sink); n != 0 || again != err {
				t.Fatalf("fatal error did not latch: consumed=%d error=%v", n, again)
			}
		})
	}
}
