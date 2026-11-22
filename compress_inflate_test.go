package maws

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/proto"
)

const (
	inflateSeqLimit     = 2 << 20
	inflateSeqCompLimit = 4 << 20
)

// inflateSeqPayloads alternates sizes around pool classes and the previous
// message's size, with a highly compressible message that takes the inflater's
// lookahead path
func inflateSeqPayloads() [][]byte {
	rng := rand.New(rand.NewSource(11))
	text := func(n int, noise int) []byte {
		p := make([]byte, n)
		for i := range p {
			p[i] = "{\"id\":7,[ab] \n"[(i/3+i/64)%14]
			if noise > 0 && rng.Intn(noise) == 0 {
				p[i] = byte(rng.Intn(256))
			}
		}
		return p
	}
	return [][]byte{
		text(100, 8), text(300000, 8), text(10, 0), {}, bytes.Repeat([]byte("ab"), 1<<19),
		text(70000, 8), text(128<<10+1, 20), text(64<<10, 4), text(5, 0), bytes.Repeat([]byte{0}, inflateSeqLimit),
		text(1, 0),
	}
}

func inflateSeqWire(t *testing.T, payloads [][]byte, tail []byte) []byte {
	var wire []byte
	for _, p := range payloads {
		wire = append(wire, deflateFrame(t, byte(frame.OpBinary), p)...)
	}
	if tail != nil {
		wire = append(wire, df{fin: true, rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: tail}.bytes()...)
	}
	return wire
}

func inflateSeqPull(wire []byte, into bool) diffResult {
	tr := &replayConn{rd: bytes.NewReader(wire)}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{
		maxMessageSize: inflateSeqLimit, maxCompressedMessageSize: inflateSeqCompLimit, compression: true,
	})
	var res diffResult
	buf := make([]byte, 0, 16)
	for {
		var mt MessageType
		var data []byte
		var err error
		if into {
			mt, data, err = c.ReadMessageInto(buf)
			buf = data
		} else {
			mt, data, err = c.ReadMessage()
		}
		if err != nil {
			res.terminal = blockingTerminal(err)
			return res
		}
		res.messages = append(res.messages, diffMsg{mt: mt, data: append([]byte(nil), data...)})
	}
}

func inflateSeqPush(wire []byte) diffResult {
	p := proto.NewParser(proto.Config{IsServer: true, Deflate: true, ReadLimit: inflateSeqLimit, CompressedReadLimit: inflateSeqCompLimit})
	defer p.Close()
	sink := &recSink{}
	_, err := p.Parse(append([]byte(nil), wire...), sink)
	return diffResult{messages: sink.messages, terminal: protoTerminal(err)}
}

// TestInflateMixedSizesPullVsPush feeds both drivers one connection's worth of
// compressed messages whose sizes alternate, starting from an empty inflate
// buffer, then ends with a rejected message
func TestInflateMixedSizesPullVsPush(t *testing.T) {
	payloads := inflateSeqPayloads()
	bomb := deflateBody(t, bytes.Repeat([]byte{'x'}, inflateSeqLimit+1))
	corrupt := append(deflateBody(t, bytes.Repeat([]byte("ab"), 1<<19)), 0x07)
	for _, tc := range []struct {
		name string
		tail []byte
		want diffTerminal
	}{
		{"over-limit", bomb, diffTerminal{kind: "protoerr", code: 1009}},
		{"corrupt-after-large-output", corrupt, diffTerminal{kind: "protoerr", code: 1002}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := inflateSeqWire(t, payloads, tc.tail)
			for name, got := range map[string]diffResult{
				"pull": inflateSeqPull(wire, false), "pull-into": inflateSeqPull(wire, true), "push": inflateSeqPush(wire),
			} {
				if got.terminal != tc.want {
					t.Errorf("%s: terminal %+v, want %+v", name, got.terminal, tc.want)
				}
				if len(got.messages) != len(payloads) {
					t.Fatalf("%s: %d messages, want %d", name, len(got.messages), len(payloads))
				}
				for i, m := range got.messages {
					if m.mt != Binary || !bytes.Equal(m.data, payloads[i]) {
						t.Fatalf("%s: message %d: got %d bytes, want %s", name, i, len(m.data), fmt.Sprint(len(payloads[i])))
					}
				}
			}
		})
	}
}
