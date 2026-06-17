package autobahn

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"time"
)

// caseDeadline bounds how long any single case may take. On a healthy run every
// case finishes in milliseconds; the bound only bites when the server hangs
// (which is itself a failure) and keeps even the multi-megabyte §9 echoes — fast
// over loopback — comfortably inside it.
const caseDeadline = 15 * time.Second

// mustHex decodes a hex string at construction time; the catalog literals are
// compile-time constants, so a decode error is a programming bug, not a runtime
// condition.
func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic("autobahn: bad hex literal " + s + ": " + err.Error())
	}
	return b
}

// tile builds an n-byte slice by repeating pattern (the Autobahn payload_len
// tiling: P*(n/len(P)) + P[:n%len(P)]).
func tile(pattern []byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = pattern[i%len(pattern)]
	}
	return out
}

// repeat builds an n-byte slice of b.
func repeat(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}

// closeFrame builds a Close frame carrying code (big-endian) followed by reason.
// A negative code yields an empty payload.
func closeFrame(code int, reason []byte) rawFrame {
	if code < 0 {
		return rawFrame{fin: true, opcode: opClose}
	}
	p := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(p, uint16(code))
	copy(p[2:], reason)
	return rawFrame{fin: true, opcode: opClose, payload: p}
}

// dataFrame builds a single complete (FIN) data frame of the given opcode.
func dataFrame(opcode byte, payload []byte) rawFrame {
	return rawFrame{fin: true, opcode: opcode, payload: payload}
}

// fragmentFrames splits payload into WS fragments of fragSize bytes: the first
// frame carries opcode, the rest are continuations, and the last carries FIN. A
// fragSize <= 0 produces a single (FIN) frame. An empty payload yields one empty
// FIN frame.
func fragmentFrames(opcode byte, payload []byte, fragSize int) []rawFrame {
	if fragSize <= 0 || fragSize >= len(payload) {
		return []rawFrame{dataFrame(opcode, payload)}
	}
	var frames []rawFrame
	for off := 0; off < len(payload); off += fragSize {
		end := off + fragSize
		if end > len(payload) {
			end = len(payload)
		}
		op := opcode
		if off != 0 {
			op = opCont
		}
		frames = append(frames, rawFrame{opcode: op, payload: payload[off:end]})
	}
	frames[len(frames)-1].fin = true
	return frames
}

// reassemble concatenates the data frames of res into one message, returning the
// message opcode (from the first data frame) and the payload. Control frames
// (pings/pongs) are ignored.
func reassemble(frames []recvFrame) (byte, []byte, error) {
	var typ byte
	var buf []byte
	seen := false
	for _, f := range frames {
		switch f.opcode {
		case opText, opBinary:
			if !seen {
				typ = f.opcode
				seen = true
			} else {
				return 0, nil, fmt.Errorf("second data opcode %#x inside echo", f.opcode)
			}
			buf = append(buf, f.payload...)
		case opCont:
			buf = append(buf, f.payload...)
		case opPing, opPong:
			// control frame interleaved with the echo: ignored here
		default:
			return 0, nil, fmt.Errorf("unexpected echo opcode %#x", f.opcode)
		}
	}
	if !seen {
		return 0, nil, fmt.Errorf("no data frame echoed")
	}
	return typ, buf, nil
}

// pongs returns the payloads of every pong frame in res, in order.
func pongPayloads(frames []recvFrame) [][]byte {
	var out [][]byte
	for _, f := range frames {
		if f.opcode == opPong {
			out = append(out, f.payload)
		}
	}
	return out
}

// hasPong reports whether any pong frame appears in res.
func hasPong(frames []recvFrame) bool {
	for _, f := range frames {
		if f.opcode == opPong {
			return true
		}
	}
	return false
}

// contains reports whether v is in s.
func contains(s []int, v int) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// fireSend writes the data frames (each chopped at chop) then the optional close
// frame, in a background goroutine, so the caller can read the echo
// concurrently. A multi-megabyte message would otherwise deadlock: the client's
// single blocking write fills the socket buffers while the server echoes back
// into a buffer the client is not draining. The send result is discarded — a
// genuine send failure surfaces through the read-side assertions — and the
// goroutine always exits, so there is no leak.
func (c *client) fireSend(chop int, frames []rawFrame, closeF *rawFrame) {
	go func() {
		if err := c.sendAll(chop, frames...); err != nil {
			return
		}
		if closeF != nil {
			_ = c.send(*closeF, 0)
		}
	}()
}

// expectEcho sends the frames that form one data message (each chopped at chop
// TCP bytes), then a clean Close(1000), and asserts the server echoed
// wantType/wantPayload and completed the close handshake with code 1000.
func expectEcho(c *client, chop int, wantType byte, wantPayload []byte, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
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
	gotType, gotPayload, err := reassemble(res.frames)
	if err != nil {
		return err
	}
	if gotType != wantType {
		return fmt.Errorf("echo opcode = %#x, want %#x", gotType, wantType)
	}
	if !bytes.Equal(gotPayload, wantPayload) {
		return fmt.Errorf("echo payload mismatch: got %d bytes, want %d", len(gotPayload), len(wantPayload))
	}
	return nil
}

// expectPongs sends the given frames (chopped at chop), then a clean
// Close(1000), and asserts the server replied with exactly wantPongs (in order)
// and closed with code 1000.
func expectPongs(c *client, chop int, wantPongs [][]byte, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
	cf := closeFrame(1000, nil)
	c.fireSend(chop, frames, &cf)
	res := c.collect()
	if res.timedOut {
		return fmt.Errorf("timed out waiting for pong + close")
	}
	if !res.closed {
		return fmt.Errorf("connection dropped before close (want clean 1000)")
	}
	if res.closeCode != 1000 {
		return fmt.Errorf("close code = %d, want 1000", res.closeCode)
	}
	got := pongPayloads(res.frames)
	if len(got) != len(wantPongs) {
		return fmt.Errorf("got %d pongs, want %d", len(got), len(wantPongs))
	}
	for i := range got {
		if !bytes.Equal(got[i], wantPongs[i]) {
			return fmt.Errorf("pong %d payload mismatch: got %x, want %x", i, got[i], wantPongs[i])
		}
	}
	return nil
}

// expectFail sends the given frames (chopped at chop) and asserts the server
// fails the connection: it must send a Close with a code in codes, or drop the
// connection (TCP reset/EOF) which the catalog accepts as a fallback. A timeout
// with neither is a failure. When noPong is set it also asserts the server sent
// no pong (used by the "+ping after the bad frame" cases).
func expectFail(c *client, chop int, codes []int, noPong bool, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
	if err := c.sendAll(chop, frames...); err != nil {
		// A mid-stream send error means the server already failed and reset; that
		// is an acceptable outcome for these cases. Try to read a close anyway.
		_ = err
	}
	res := c.collect()
	if res.timedOut {
		return fmt.Errorf("timed out; server did not fail the connection (want close %v)", codes)
	}
	if noPong && hasPong(res.frames) {
		return fmt.Errorf("server sent a pong but should not have (want close %v)", codes)
	}
	if res.closed {
		if !contains(codes, res.closeCode) {
			return fmt.Errorf("close code = %d, want one of %v", res.closeCode, codes)
		}
		return nil
	}
	if res.dropped {
		return nil // TCP drop without a readable close is acceptable per CASES.md
	}
	return fmt.Errorf("no close and no drop")
}

// expectCleanClose sends the given close-handshake frames and asserts the server
// completed a clean close with a code in wantCodes. Used by §7 close cases where
// the client initiates the close.
func expectCleanClose(c *client, wantCodes []int, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
	if err := c.sendAll(0, frames...); err != nil {
		return fmt.Errorf("send: %w", err)
	}
	res := c.collect()
	if res.timedOut {
		return fmt.Errorf("timed out waiting for close echo (want %v)", wantCodes)
	}
	if !res.closed {
		return fmt.Errorf("connection dropped before close echo (want %v)", wantCodes)
	}
	if !contains(wantCodes, res.closeCode) {
		return fmt.Errorf("close code = %d, want one of %v", res.closeCode, wantCodes)
	}
	if hasPong(res.frames) {
		return fmt.Errorf("unexpected pong during close handshake")
	}
	return nil
}

// exercise sends the given frames and drains the connection without asserting
// any particular outcome. Used by INFORMATIONAL cases, which always pass.
func exercise(c *client, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
	c.fireSend(0, frames, nil)
	_ = c.collect()
	return nil
}
