package autobahn

import (
	"bytes"
	"compress/flate"
	"fmt"
	"io"
	"strings"
)

const stdDeflateOffer = "permessage-deflate; client_no_context_takeover; server_no_context_takeover"

var pmdSizes = []int{0, 16, 256, 1024, 8192, 65536}

var pmdModes = []struct{ chop, frag int }{
	{0, 0},
	{64, 0},
	{0, 32},
}

func deflate(src []byte) []byte {
	var buf bytes.Buffer
	fw, err := flate.NewWriter(&buf, flate.DefaultCompression)
	if err != nil {
		panic("autobahn: flate.NewWriter: " + err.Error())
	}
	if len(src) > 0 {
		_, _ = fw.Write(src)
	}
	_ = fw.Flush()
	out := buf.Bytes()
	if n := len(out); n >= 4 && out[n-4] == 0x00 && out[n-3] == 0x00 && out[n-2] == 0xff && out[n-1] == 0xff {
		out = out[:n-4]
	}
	return out
}

func inflate(comp []byte) ([]byte, error) {
	r := flate.NewReader(io.MultiReader(bytes.NewReader(comp), bytes.NewReader([]byte{0x00, 0x00, 0xff, 0xff})))
	defer r.Close()
	out, err := io.ReadAll(r)
	if err == io.ErrUnexpectedEOF {
		err = nil
	}
	return out, err
}

func (c *client) dataMessageFrames(opcode byte, body []byte, fragSize int) []rawFrame {
	payload := body
	rsv1 := false
	if c.compressed && len(body) > 0 {
		payload = deflate(body)
		rsv1 = true
	}
	frames := fragmentFrames(opcode, payload, fragSize)
	frames[0].rsv1 = rsv1
	return frames
}

func reassembleMessage(frames []recvFrame) (byte, []byte, error) {
	var typ byte
	var buf []byte
	seen, compressed := false, false
	for _, f := range frames {
		switch f.opcode {
		case opText, opBinary:
			if seen {
				return 0, nil, fmt.Errorf("second data opcode %#x inside echo", f.opcode)
			}
			typ, seen = f.opcode, true
			compressed = f.rsv&0x40 != 0
			buf = append(buf, f.payload...)
		case opCont:
			buf = append(buf, f.payload...)
		case opPing, opPong:
		default:
			return 0, nil, fmt.Errorf("unexpected echo opcode %#x", f.opcode)
		}
	}
	if !seen {
		return 0, nil, fmt.Errorf("no data frame echoed")
	}
	if compressed {
		out, err := inflate(buf)
		if err != nil {
			return 0, nil, fmt.Errorf("inflate echo: %w", err)
		}
		buf = out
	}
	return typ, buf, nil
}

func expectEchoMsg(c *client, chop, fragSize int, wantType byte, wantBody []byte) error {
	c.setDeadline(caseDeadline)
	frames := c.dataMessageFrames(wantType, wantBody, fragSize)
	cf := closeFrame(1000, nil)
	c.fireSend(chop, frames, &cf)
	res := c.collect()
	if res.timedOut {
		return fmt.Errorf("timed out waiting for echo + close 1000")
	}
	if !res.closed {
		return fmt.Errorf("connection dropped before close (want clean 1000)")
	}
	if res.closeCode != 1000 {
		return fmt.Errorf("close code = %d, want 1000", res.closeCode)
	}
	gotType, gotBody, err := reassembleMessage(res.frames)
	if err != nil {
		return err
	}
	if gotType != wantType {
		return fmt.Errorf("echo opcode = %#x, want %#x", gotType, wantType)
	}
	if !bytes.Equal(gotBody, wantBody) {
		return fmt.Errorf("echo payload mismatch: got %d bytes, want %d", len(gotBody), len(wantBody))
	}
	return nil
}

func section12() []acase {
	payloads := []struct {
		op   byte
		make func(n int) []byte
	}{
		{opText, func(n int) []byte { return repeat('*', n) }},
		{opBinary, func(n int) []byte { return repeat(0xFE, n) }},
		{opText, func(n int) []byte { return tile([]byte("BAsd7&jh23"), n) }},
		{opBinary, func(n int) []byte { return tile(mustHex("00fe23faf0"), n) }},
		{opText, func(n int) []byte { return tile([]byte(`{"key":"value","num":1234567890},`), n) }},
	}
	var cs []acase
	for pi, pl := range payloads {
		pl := pl
		vi := 0
		for _, sz := range pmdSizes {
			for _, m := range pmdModes {
				sz, m := sz, m
				vi++
				cs = append(cs, acase{
					id:        fmt.Sprintf("12.%d.%d", pi+1, vi),
					dialOffer: stdDeflateOffer,
					run: func(c *client) error {
						if !c.compressed {
							return fmt.Errorf("server did not negotiate permessage-deflate (response ext %q)", c.acceptedExt)
						}
						return expectEchoMsg(c, m.chop, m.frag, pl.op, pl.make(sz))
					},
				})
			}
		}
	}
	return cs
}

func section13() []acase {
	pmdText := func(n int) []byte { return tile([]byte("The quick brown fox jumps over 0123456789. "), n) }

	okFamily := func(sub int, offer func(vi int) string) []acase {
		var cs []acase
		vi := 0
		for _, sz := range pmdSizes {
			for _, m := range pmdModes {
				sz, m := sz, m
				vi++
				vix := vi
				cs = append(cs, acase{
					id:        fmt.Sprintf("13.%d.%d", sub, vix),
					dialOffer: offer(vix),
					run: func(c *client) error {
						if !c.compressed {
							return fmt.Errorf("server did not negotiate permessage-deflate (offer %q, response ext %q)", offer(vix), c.acceptedExt)
						}
						return expectEchoMsg(c, m.chop, m.frag, opText, pmdText(sz))
					},
				})
			}
		}
		return cs
	}

	declinedFamily := func(sub int, offer func(vi int) string) []acase {
		var cs []acase
		vi := 0
		for _, sz := range pmdSizes {
			for _, m := range pmdModes {
				sz, m := sz, m
				vi++
				vix := vi
				cs = append(cs, acase{
					id:        fmt.Sprintf("13.%d.%d", sub, vix),
					dialOffer: offer(vix),
					declined:  true,
					run: func(c *client) error {
						if c.compressed {
							return fmt.Errorf("server accepted a reduced server_max_window_bits offer %q (response ext %q); it cannot honor a reduced compress window and must decline", offer(vix), c.acceptedExt)
						}
						if strings.Contains(c.acceptedExt, "server_max_window_bits") {
							return fmt.Errorf("decline response still carries server_max_window_bits: %q", c.acceptedExt)
						}
						return expectEchoMsg(c, m.chop, m.frag, opText, pmdText(sz))
					},
				})
			}
		}
		return cs
	}

	var cs []acase
	cs = append(cs, okFamily(1, func(int) string { return stdDeflateOffer })...)
	cs = append(cs, okFamily(2, func(int) string { return "permessage-deflate" })...)
	cs = append(cs, declinedFamily(3, func(vi int) string {
		return fmt.Sprintf("permessage-deflate; server_max_window_bits=%d", 8+(vi-1)%7)
	})...)
	cs = append(cs, okFamily(4, func(vi int) string {
		return fmt.Sprintf("permessage-deflate; client_max_window_bits=%d", 8+(vi-1)%8)
	})...)
	cs = append(cs, declinedFamily(5, func(vi int) string {
		return fmt.Sprintf("permessage-deflate; client_no_context_takeover; server_max_window_bits=%d", 8+(vi-1)%7)
	})...)
	cs = append(cs, okFamily(6, func(int) string { return "permessage-deflate; client_no_context_takeover" })...)
	cs = append(cs, okFamily(7, func(int) string { return "permessage-deflate; server_no_context_takeover" })...)
	return cs
}
