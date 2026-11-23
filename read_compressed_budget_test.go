package maws

import (
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/proto"
)

func flushPerByte(t testing.TB, src []byte) []byte {
	t.Helper()
	var wire bytes.Buffer
	w, err := flate.NewWriter(&wire, flate.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range src {
		if _, err := w.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	comp := bytes.Clone(wire.Bytes()[:wire.Len()-4])
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return comp
}

func TestReadLimitFlushPerByte(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 128)
	comp := flushPerByte(t, src)
	if len(comp) != 1404 {
		t.Fatalf("compressed fixture = %d bytes, want 1404", len(comp))
	}
	wire := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes()
	if _, got, err := pullReadOnce(t, wire, int64(len(src))); err != nil || !bytes.Equal(got, src) {
		t.Fatalf("pull = %d bytes, %v", len(got), err)
	}
	if msgs, err := pushReadOnce(wire, int64(len(src))); err != nil || len(msgs) != 1 || !bytes.Equal(msgs[0].data, src) {
		t.Fatalf("push = %v, %v", msgs, err)
	}
}

func TestCompressedReadBudget(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 128)
	comp := flushPerByte(t, src)
	half := len(comp) / 2
	wire := cat(
		df{rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp[:half]}.bytes(),
		df{fin: true, opcode: byte(frame.OpPing), masked: true, payload: []byte("ping")}.bytes(),
		df{fin: true, opcode: byte(frame.OpContinuation), masked: true, payload: comp[half:]}.bytes(),
	)
	for _, tc := range []struct {
		name   string
		limit  int64
		tooBig bool
	}{
		{name: "exact encoded size", limit: int64(len(comp))},
		{name: "below encoded size", limit: int64(len(comp) - 1), tooBig: true},
		{name: "unlimited", limit: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, tr := newDeflateServer(t, wire)
			c.SetReadLimit(int64(len(src)))
			c.SetCompressedReadLimit(tc.limit)
			_, got, err := c.ReadMessage()
			if tc.tooBig {
				if !errors.Is(err, errReadLimit) {
					t.Fatalf("pull error = %v", err)
				}
				if code, ok := serverCloseCode(tr.written.Bytes()); !ok || code != 1009 {
					t.Fatalf("pull close = %d, present = %v", code, ok)
				}
			} else if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("pull = %q, %v", got, err)
			}
			for _, chunk := range []func([]byte) [][]byte{byteChunks, randChunks(731)} {
				p := proto.NewParser(proto.Config{IsServer: true, Deflate: true, ReadLimit: int64(len(src)), CompressedReadLimit: tc.limit})
				sink := &recSink{}
				var err error
				for _, part := range chunk(wire) {
					if _, err = p.Parse(bytes.Clone(part), sink); err != nil {
						break
					}
				}
				if tc.tooBig {
					if !isProtoStatus(err, proto.StatusMessageTooBig) || len(sink.messages) != 0 {
						t.Fatalf("push = %v, %v", sink.messages, err)
					}
				} else if err != nil || len(sink.messages) != 1 || !bytes.Equal(sink.messages[0].data, src) {
					t.Fatalf("push = %v, %v", sink.messages, err)
				}
			}
		})
	}
}

func TestCompressedReadBudgetChangeAfterNextReader(t *testing.T) {
	src := bytes.Repeat([]byte("a"), 128)
	comp := flushPerByte(t, src)
	wire := cat(
		df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: comp}.bytes(),
		df{fin: true, opcode: byte(frame.OpBinary), masked: true, payload: []byte("next")}.bytes(),
	)
	for _, abandon := range []bool{false, true} {
		t.Run(fmt.Sprintf("abandon=%v", abandon), func(t *testing.T) {
			c, tr := newDeflateServer(t, wire)
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			c.SetCompressedReadLimit(int64(len(comp) - 1))
			c.SetReadLimit(0)
			if abandon {
				_, _, err = c.NextReader()
			} else {
				_, err = io.ReadAll(r)
			}
			if !errors.Is(err, errReadLimit) {
				t.Fatalf("read error = %v, want read limit", err)
			}
			if code, ok := serverCloseCode(tr.written.Bytes()); !ok || code != 1009 {
				t.Fatalf("close = %d, present = %v", code, ok)
			}
		})
	}
}

func TestCompressedReadBudgetIndependentOfDecodedLimit(t *testing.T) {
	wire := deflateFrame(t, byte(frame.OpBinary), make([]byte, 129))
	c, _ := newDeflateServer(t, wire)
	c.SetCompressedReadLimit(0)
	c.SetReadLimit(128)
	if _, _, err := c.ReadMessage(); !errors.Is(err, errReadLimit) {
		t.Fatalf("unlimited wire budget disabled decoded limit: %v", err)
	}
	plain := df{fin: true, opcode: byte(frame.OpBinary), masked: true, payload: make([]byte, 128)}.bytes()
	c, _ = newDeflateServer(t, plain)
	c.SetCompressedReadLimit(1)
	c.SetReadLimit(128)
	if _, got, err := c.ReadMessage(); err != nil || len(got) != 128 {
		t.Fatalf("compressed budget limited uncompressed message: %d, %v", len(got), err)
	}
}

func TestCompressedReadBufferCapacity(t *testing.T) {
	for _, limit := range []int{300, 700, 150 << 10, 300 << 10} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			payload := make([]byte, limit)
			wire := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: payload}.bytes()
			c, _ := newDeflateServer(t, wire)
			c.SetCompressedReadLimit(int64(limit))
			c.readCompBuf = make([]byte, 0, limit*2)
			if _, _, err := c.NextReader(); err != nil {
				t.Fatal(err)
			}
			got, err := c.collectCompressed()
			if err != nil || len(got) != limit || cap(got) > limit {
				t.Fatalf("collected len=%d cap=%d, err=%v, budget=%d", len(got), cap(got), err, limit)
			}
			c.releaseComp()
		})
	}
}

func TestReadLimitRFCMultiBlockMessage(t *testing.T) {
	// RFC 7692 section 7.2.3.5 encodes Hello across two data blocks and an empty block
	comp := []byte{0xf2, 0x48, 0x05, 0x00, 0x00, 0x00, 0xff, 0xff, 0xca, 0xc9, 0xc9, 0x07, 0x00}
	wire := df{fin: true, rsv1: true, opcode: byte(frame.OpText), masked: true, payload: comp}.bytes()
	if _, got, err := pullReadOnce(t, wire, 5); err != nil || string(got) != "Hello" {
		t.Fatalf("pull = %q, %v", got, err)
	}
	if msgs, err := pushReadOnce(wire, 5); err != nil || len(msgs) != 1 || string(msgs[0].data) != "Hello" {
		t.Fatalf("push = %v, %v", msgs, err)
	}
}

func TestDefaultCompressedBudgetRejectsHeader(t *testing.T) {
	var wire [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(wire[:], frame.Header{
		FIN: true, RSV1: true, Opcode: frame.OpBinary, Masked: true,
		Length: defaultMaxCompressedMessageSize + 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	c, tr := newDeflateServer(t, wire[:n])
	c.SetReadLimit(0)
	if _, _, err := c.NextReader(); !errors.Is(err, errReadLimit) {
		t.Fatalf("header error = %v, want independent wire budget rejection", err)
	}
	if len(c.readCompBuf) != 0 || c.readCompRef != nil {
		t.Fatal("rejected header allocated a compressed accumulator")
	}
	if code, ok := serverCloseCode(tr.written.Bytes()); !ok || code != 1009 {
		t.Fatalf("close = %d, present = %v", code, ok)
	}
}

// A final frame above MaxMid is not presized from the decaying hint, matching
// the push parser: the accumulator grows with the bytes delivered
func TestLargeFinalFrameIgnoresHint(t *testing.T) {
	const size = 5 << 19 // 2.5 MiB
	wire := df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: make([]byte, size)}.bytes()
	c, _ := newDeflateServer(t, wire)
	c.SetCompressedReadLimit(64 << 20)
	c.readCompHint = 8 << 20
	if _, _, err := c.NextReader(); err != nil {
		t.Fatal(err)
	}
	got, err := c.collectCompressed()
	if err != nil || len(got) != size {
		t.Fatalf("collected len=%d err=%v", len(got), err)
	}
	if cap(got) > 4<<20 {
		t.Fatalf("accumulator cap %d, want growth to at most 4 MiB, not the 8 MiB hint", cap(got))
	}
	c.releaseComp()
}
