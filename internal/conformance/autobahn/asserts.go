package autobahn

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"time"
)

// caseDeadline bounds how long a single case waits on the connection before
// giving up and reporting a timeout.
const caseDeadline = 15 * time.Second

// mustHex decodes a hex literal or panics; used for compile-time-fixed vectors.
func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic("autobahn: bad hex literal " + s + ": " + err.Error())
	}
	return b
}

func tile(pattern []byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = pattern[i%len(pattern)]
	}
	return out
}

func repeat(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return out
}

// closeFrame builds a Close frame. A negative code yields a bodyless Close (no
// status payload at all), used to exercise empty-close handling.
func closeFrame(code int, reason []byte) rawFrame {
	if code < 0 {
		return rawFrame{fin: true, opcode: opClose}
	}
	p := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(p, uint16(code))
	copy(p[2:], reason)
	return rawFrame{fin: true, opcode: opClose, payload: p}
}

func dataFrame(opcode byte, payload []byte) rawFrame {
	return rawFrame{fin: true, opcode: opcode, payload: payload}
}

// fragmentFrames splits payload into FIN-terminated fragments of fragSize bytes:
// the first carries opcode, the rest are continuations. A non-positive or
// oversized fragSize yields a single unfragmented frame.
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

// reassemble joins the data frames of an echoed message into (type, payload),
// ignoring ping/pong and rejecting a second data opcode or any unexpected opcode.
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
		default:
			return 0, nil, fmt.Errorf("unexpected echo opcode %#x", f.opcode)
		}
	}
	if !seen {
		return 0, nil, fmt.Errorf("no data frame echoed")
	}
	return typ, buf, nil
}

func pongPayloads(frames []recvFrame) [][]byte {
	var out [][]byte
	for _, f := range frames {
		if f.opcode == opPong {
			out = append(out, f.payload)
		}
	}
	return out
}

func hasPong(frames []recvFrame) bool {
	for _, f := range frames {
		if f.opcode == opPong {
			return true
		}
	}
	return false
}

func contains(s []int, v int) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// fireSend writes frames (and an optional trailing Close) from a separate
// goroutine so the case can call collect concurrently. The server may begin
// echoing before all input is written, and writing inline would deadlock on a
// full socket buffer for the large §9 payloads.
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

// expectEcho sends frames followed by a clean Close and asserts the server
// echoes back exactly (wantType, wantPayload) and replies with close code 1000.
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

// expectPongs sends frames followed by a clean Close and asserts the pong
// payloads received, in order, equal wantPongs with a 1000 close.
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

// expectFail asserts the server fails the connection: it accepts either a Close
// frame carrying one of codes or an outright TCP drop (failing by drop is
// conformant). When noPong is set, any pong before the failure is a failure.
func expectFail(c *client, chop int, codes []int, noPong bool, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
	if err := c.sendAll(chop, frames...); err != nil {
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
		return nil
	}
	return fmt.Errorf("no close and no drop")
}

// expectCleanClose drives the close handshake and asserts the server's echoed
// close code is one of wantCodes, with no pong in between.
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

// exercise fires frames and discards whatever comes back; used by informational
// cases that only need to confirm the server stays alive (never returns an error).
func exercise(c *client, frames ...rawFrame) error {
	c.setDeadline(caseDeadline)
	c.fireSend(0, frames, nil)
	_ = c.collect()
	return nil
}
