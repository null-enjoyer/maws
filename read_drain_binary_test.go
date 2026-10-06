package maws

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
)

func TestDrainAbandonedCompressedBinary(t *testing.T) {
	const limit = 4096
	for _, tc := range []struct {
		name string
		comp []byte
		want error
		code StatusCode
	}{
		{name: "at limit", comp: deflateBody(t, bytes.Repeat([]byte{0xff}, limit))},
		{name: "over limit", comp: deflateBody(t, make([]byte, limit+1)), want: errReadLimit, code: StatusMessageTooBig},
		{name: "invalid deflate", comp: []byte{0x07}, want: errInvalidDeflate, code: StatusProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			half := len(tc.comp) / 2
			wire := cat(
				df{rsv1: true, opcode: byte(frame.OpBinary), masked: true, payload: tc.comp[:half]}.bytes(),
				df{fin: true, opcode: byte(frame.OpPing), masked: true, payload: []byte("ping")}.bytes(),
				df{fin: true, opcode: byte(frame.OpContinuation), masked: true, payload: tc.comp[half:]}.bytes(),
				df{fin: true, opcode: byte(frame.OpBinary), masked: true, payload: []byte("ok")}.bytes(),
			)
			c, tr := newDeflateServer(t, wire)
			if _, _, err := c.NextReader(); err != nil {
				t.Fatal(err)
			}
			c.SetReadLimit(limit)
			_, r, err := c.NextReader()
			if !errors.Is(err, tc.want) {
				t.Fatalf("abandon: got %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				if code, ok := serverCloseCode(tr.written.Bytes()); !ok || code != int(tc.code) {
					t.Fatalf("close code = %d, present = %v, want %d", code, ok, tc.code)
				}
				if _, _, again := c.NextReader(); again != err {
					t.Fatalf("terminal error changed: %v -> %v", err, again)
				}
			} else if got, err := io.ReadAll(r); err != nil || string(got) != "ok" {
				t.Fatalf("trailing message = %q, %v", got, err)
			}
			if pongs := extractServerPongs(tr.written.Bytes()); len(pongs) != 1 || string(pongs[0]) != "ping" {
				t.Fatalf("pongs = %q, want ping", pongs)
			}
			if c.readCompRef != nil || c.readInflatedRef != nil {
				t.Fatal("abandoned message retained a pooled buffer")
			}
		})
	}
}
