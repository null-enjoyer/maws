package autobahn

import (
	"bytes"
	"compress/flate"
	"fmt"
	"io"
	"strings"
)

// This file extends the Go-native harness to permessage-deflate (RFC 7692),
// driving Autobahn §12 (compressed payloads, 90 cases) and §13 (parameter
// negotiation, 126 cases). The raw client deflates outgoing data frames and
// inflates incoming RSV1 data frames with no context takeover (a fresh
// flate.Writer/Reader per message), mirroring what the maws server does.

// stdDeflateOffer is the standard no-context-takeover permessage-deflate offer
// (byte-identical to gorilla/websocket's client offer). The maws server
// accepts it and responds with both no-context-takeover flags.
const stdDeflateOffer = "permessage-deflate; client_no_context_takeover; server_no_context_takeover"

// pmdSizes is the message-size ladder exercised by every §12/§13 payload (a
// compressed mirror of the §1 ladder, kept ≤64 KiB so the 216 fresh-connection
// cases stay fast over loopback).
var pmdSizes = []int{0, 16, 256, 1024, 8192, 65536}

// pmdModes is the per-size delivery matrix: a single whole frame, the same frame
// TCP-chopped, and the wire payload split into WS fragments (RSV1 on the first
// fragment only). 6 sizes × 3 modes = 18 variants per payload/parameter family.
var pmdModes = []struct{ chop, frag int }{
	{0, 0},  // single frame, whole
	{64, 0}, // single frame, TCP-chopped into 64-byte segments
	{0, 32}, // wire payload split into 32-byte WS fragments
}

// deflate compresses src into an RFC 7692 §7.2.1 permessage-deflate message
// body: a DEFLATE stream sync-flushed with the trailing 00 00 FF FF empty-block
// marker stripped. A fresh writer per call means no context takeover.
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

// inflate decompresses a permessage-deflate message body: the 00 00 FF FF marker
// is re-appended (RFC 7692 §7.2.1) and a fresh reader (no context takeover)
// inflates it. The appended marker is a non-final block, so the inflater reports
// io.ErrUnexpectedEOF once the body is complete — that is the expected clean end,
// not a failure.
func inflate(comp []byte) ([]byte, error) {
	r := flate.NewReader(io.MultiReader(bytes.NewReader(comp), bytes.NewReader([]byte{0x00, 0x00, 0xff, 0xff})))
	defer r.Close()
	out, err := io.ReadAll(r)
	if err == io.ErrUnexpectedEOF {
		err = nil
	}
	return out, err
}

// dataMessageFrames builds the WS frames for one data message of opcode with the
// given body, honoring the negotiated compression state. When compression was
// negotiated and body is non-empty, body is deflated and the (optionally
// fragmented) compressed bytes carry RSV1 on the first frame (RFC 7692
// §7.2.3.1); otherwise the raw body is sent uncompressed. fragSize<=0 sends a
// single frame; otherwise the wire payload is split into fragSize WS fragments.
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

// reassembleMessage reassembles the echoed data message from the collected
// frames, decompressing it when the first data frame carried RSV1. Control
// frames interleaved with the echo are ignored.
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
			compressed = f.rsv&0x40 != 0 // RSV1
			buf = append(buf, f.payload...)
		case opCont:
			buf = append(buf, f.payload...)
		case opPing, opPong:
			// interleaved control frame: ignored here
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

// expectEchoMsg sends one data message (built honoring the negotiated compression
// state, chopped at chop TCP bytes and fragmented at fragSize) then a clean
// Close(1000), and asserts the server echoed wantType/wantBody (after any
// decompression) and completed the close handshake with code 1000.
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

// --- §12 Compression: different payloads (90) --------------------------------
//
// Five payload families (mirroring §1/§9), each tested over the 18-variant
// size×mode matrix: the client sends a compressed message, the server echoes it
// (its echo is itself compressed), and the round-trip payload must match.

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

// --- §13 Compression: different parameters (126) -----------------------------
//
// Seven parameter families, each over the same 18-variant size×mode matrix. Five
// are negotiated (compression on, compressed echo). The reduced
// server_max_window_bits families (13.3 / 13.5, 18 each = 36) are conformantly
// DECLINED: stdlib compress/flate cannot emit a reduced compress window, so the
// server responds without server_max_window_bits (here, without the extension at
// all) and the connection runs uncompressed — the conformant-decline equivalent
// of Autobahn's UNIMPLEMENTED. Those assert a valid decline plus a working
// uncompressed echo.

func section13() []acase {
	// pmdText is the §13 echo payload: valid UTF-8 (so both the compressed and
	// the uncompressed-decline paths pass text validation), reasonably
	// compressible.
	pmdText := func(n int) []byte { return tile([]byte("The quick brown fox jumps over 0123456789. "), n) }

	// okFamily builds the 18 OK variants for one parameter family: offer(vi)
	// yields the per-variant Sec-WebSocket-Extensions offer (vi is 1..18).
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

	// declinedFamily builds the 18 declined variants for a reduced-server-window
	// family: the server must NOT accept the reduced window (no
	// server_max_window_bits in the response — here no extension at all) and the
	// connection must still echo (uncompressed).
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
	// 13.1: standard no-context-takeover (both directions).
	cs = append(cs, okFamily(1, func(int) string { return stdDeflateOffer })...)
	// 13.2: bare permessage-deflate (no parameters; server forces both NCT).
	cs = append(cs, okFamily(2, func(int) string { return "permessage-deflate" })...)
	// 13.3: reduced server_max_window_bits (8..14) → DECLINED.
	cs = append(cs, declinedFamily(3, func(vi int) string {
		return fmt.Sprintf("permessage-deflate; server_max_window_bits=%d", 8+(vi-1)%7)
	})...)
	// 13.4: client_max_window_bits (8..15) → accepted (server decompresses the
	// client→server stream regardless of the agreed client window).
	cs = append(cs, okFamily(4, func(vi int) string {
		return fmt.Sprintf("permessage-deflate; client_max_window_bits=%d", 8+(vi-1)%8)
	})...)
	// 13.5: client_no_context_takeover + reduced server_max_window_bits → DECLINED.
	cs = append(cs, declinedFamily(5, func(vi int) string {
		return fmt.Sprintf("permessage-deflate; client_no_context_takeover; server_max_window_bits=%d", 8+(vi-1)%7)
	})...)
	// 13.6: client_no_context_takeover only → accepted.
	cs = append(cs, okFamily(6, func(int) string { return "permessage-deflate; client_no_context_takeover" })...)
	// 13.7: server_no_context_takeover only → accepted.
	cs = append(cs, okFamily(7, func(int) string { return "permessage-deflate; server_no_context_takeover" })...)
	return cs
}
