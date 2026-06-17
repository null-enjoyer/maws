package ws

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/nickeodash/maws/internal/frame"
)

// Wire-format bit positions in the fixed 2-byte header (RFC 6455 §5.2), needed
// for the fail-fast fixed-header validation before the full header is decoded.
// internal/frame keeps these unexported, so they are mirrored here.
const (
	frameFINBit   byte = 0x80 // byte 0: final-fragment flag
	frameMaskBit  byte = 0x80 // byte 1: payload-masked flag
	frameLen7Bits byte = 0x7f // byte 1: 7-bit payload length / extended-length marker
)

// Read-path sentinel errors. These are self-detected failures, NOT peer closes,
// so CloseStatus reports them as -1 (they are not *closeError). Each is paired
// with the close frame the read path sends to the peer before surfacing it.
var (
	// errReadLimit: an inbound message exceeded SetReadLimit/MaxMessageSize.
	// Wire response: close 1009 (RFC 6455 §7.4.1 "message too big").
	errReadLimit = errors.New("ws: read limit exceeded")
	// errInvalidUTF8: a text message contained invalid UTF-8 (RFC 6455 §8.1 /
	// RFC 3629). Wire response: close 1007 ("invalid frame payload data").
	errInvalidUTF8 = errors.New("ws: invalid UTF-8 in text message")
	// errUnexpectedEOF: the transport ended mid-stream. Returned (never bare
	// io.EOF, which the message reader reserves for clean end-of-message) so an
	// io.Copy/io.ReadAll consumer sees truncation, not a silent short read.
	errUnexpectedEOF = errors.New("ws: unexpected EOF")
	// errEngineRead is returned by every read method (ReadMessage/NextReader) on
	// an Engine-delivered Conn (H2). The Engine builds the Conn with a nil
	// bufio.Reader because it drives reads through its own push parser and
	// delivers complete messages to Handler.Handle; the Conn is WRITE-ONLY. Without
	// this guard the read path would dereference the nil reader and panic.
	errEngineRead = errors.New("ws: read methods are unavailable on an Engine connection; the Engine delivers messages to Handler.Handle")
)

// protocolError is a self-detected RFC 6455 framing violation. The connection is
// failed with close 1002 carrying msg as the reason. It is deliberately a
// distinct type from closeError so CloseStatus reports it as "not a peer close".
type protocolError struct{ msg string }

func (e *protocolError) Error() string { return "ws: protocol error: " + e.msg }

// mapReadErr converts a transport read error into the permanent observable. A
// dead stream surfaces as io.EOF (nothing read) or io.ErrUnexpectedEOF (partial
// read); both become errUnexpectedEOF. Everything else (timeouts, resets) passes
// through. A bare io.EOF must never reach the caller, since the message reader
// uses (0, io.EOF) as its clean end-of-message signal.
func mapReadErr(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errUnexpectedEOF
	}
	return err
}

// fatalReadError records err as the connection's permanent read error and
// returns the recorded value. Only the first error sticks (RFC permanence: once
// a read fails, every later read returns the same error).
func (c *Conn) fatalReadError(err error) error {
	if c.readErr == nil {
		c.readErr = err
	}
	return c.readErr
}

// failProtocol fails the connection on a framing violation: it best-effort sends
// close 1002 with reason, then records and returns the permanent protocol error.
func (c *Conn) failProtocol(reason string) error {
	_ = c.writeControl(frame.OpClose, formatClose(StatusProtocolError, reason))
	return c.fatalReadError(&protocolError{msg: reason})
}

// advanceFrame reads exactly one frame header and dispatches it. Control frames
// are consumed whole (payload ≤125, guaranteed by DecodeHeader) before
// returning; a data frame updates the frame cursor and enforces the read limit.
// Every error it returns is permanent.
func (c *Conn) advanceFrame() error {
	if _, err := io.ReadFull(c.br, c.readHeaderBuf[:2]); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	b0, b1 := c.readHeaderBuf[0], c.readHeaderBuf[1]

	// Validate everything derivable from the fixed 2 header bytes plus the
	// connection's message state BEFORE reading the rest of the header, so a
	// frame whose fixed header is already a violation fails fast (and a
	// truncated extended length / mask key behind such a header never masks the
	// real cause). All of these fail the connection with close 1002.
	//
	// RSV1 is the permessage-deflate per-message bit (RFC 7692 §7.2.3.1): legal
	// ONLY on the first frame of a data message when compression was negotiated
	// (rsv1OK). On a continuation or control frame, or with no negotiation, it is
	// still a violation. RSV2/RSV3 are never legal — no extension defines them.
	op := frame.Opcode(b0 & 0x0f)
	rsv1OK := c.readDeflate && c.readMsgType == 0 && (op == frame.OpText || op == frame.OpBinary)
	if b0&(frame.RSV2Bit|frame.RSV3Bit) != 0 || (b0&frame.RSV1Bit != 0 && !rsv1OK) {
		return c.failProtocol("RSV bit set without negotiated extension")
	}
	masked := b1&frameMaskBit != 0
	switch {
	case op.IsReserved():
		return c.failProtocol("reserved opcode")
	case op.IsControl():
		// Control frames must not be fragmented and carry ≤125 payload bytes
		// (RFC 6455 §5.5). The 7-bit length 126/127 announces a >125 length.
		if b0&frameFINBit == 0 {
			return c.failProtocol("fragmented control frame")
		}
		if b1&frameLen7Bits > frame.MaxControlPayload {
			return c.failProtocol("control frame payload too long")
		}
	case op == frame.OpContinuation:
		// A continuation with no message in progress is an orphan (§5.4).
		if c.readMsgType == 0 {
			return c.failProtocol("unexpected continuation frame")
		}
	default: // OpText / OpBinary: a new data message
		// A new data opcode while a message is in progress is interleaved data,
		// illegal between fragments (§5.4).
		if c.readMsgType != 0 {
			return c.failProtocol("expected continuation frame")
		}
	}
	// Masking direction: a server requires masked client frames, a client
	// requires unmasked server frames (RFC 6455 §5.1).
	if masked != c.isServer {
		if c.isServer {
			return c.failProtocol("unmasked frame from client")
		}
		return c.failProtocol("masked frame from server")
	}

	// Read the remainder of the header (extended length + masking key) now that
	// the fixed header is known valid, then decode the whole prefix.
	hdrEnd := frame.HeaderSize(b0, b1)
	if hdrEnd > 2 {
		if _, err := io.ReadFull(c.br, c.readHeaderBuf[2:hdrEnd]); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
	}
	h, _, err := frame.DecodeHeader(c.readHeaderBuf[:hdrEnd])
	if err != nil {
		// The fixed-header violations above are already handled; what remains is
		// a length-encoding violation (non-minimal length, or a 64-bit length
		// with the high bit set, RFC 6455 §5.2): a framing protocol error.
		return c.failProtocol("invalid frame length encoding")
	}

	if h.Opcode.IsControl() {
		return c.handleControl(h)
	}

	// Data frame: update the message/read-limit state. The continuation vs.
	// new-message validation already ran in the fixed-header precheck above.
	if h.Opcode == frame.OpContinuation {
		c.readMsgCount += h.Length
	} else {
		c.readMsgCount = h.Length
		// The first frame's RSV1 marks the whole message compressed (RFC 7692
		// §7.2.3.1). h.RSV1 is true here only when rsv1OK held above (negotiated +
		// first data frame), so a non-negotiated RSV1 never reaches this point.
		c.readCompressed = h.RSV1
		if h.Opcode == frame.OpText {
			c.readMsgType = Text
			c.readUTF8.Reset()
		} else {
			c.readMsgType = Binary
		}
	}
	if c.readLimit > 0 && c.readMsgCount > c.readLimit {
		// Close 1009 with an empty reason, then the permanent ErrReadLimit.
		_ = c.writeControl(frame.OpClose, formatClose(StatusMessageTooBig, ""))
		return c.fatalReadError(errReadLimit)
	}
	c.readFinal = h.FIN
	c.readRemaining = h.Length
	c.readMasked = h.Masked
	c.readMaskKey = h.MaskKey
	c.readMaskPos = 0
	return nil
}

// handleControl consumes one control frame whole and acts on it: ping → reply
// with a pong echoing the payload (RFC 6455 §5.5.3); pong → ignore (§5.5.3);
// close → run the close handshake and surface the result. The header's length
// is ≤125 (DecodeHeader guarantees it for control frames).
func (c *Conn) handleControl(h frame.Header) error {
	payload := c.readControlBuf[:h.Length]
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	if h.Masked {
		frame.Mask(h.MaskKey, 0, payload)
	}
	switch h.Opcode {
	case frame.OpPing:
		// Automatic pong (RFC 6455 §5.5.2/§5.5.3). The write may fail (e.g. we
		// already sent a close); that is intentionally swallowed so a control
		// reply never displaces the data/close error the caller is owed.
		_ = c.writeControl(frame.OpPong, payload)
		return nil
	case frame.OpPong:
		return nil // unsolicited or solicited pong: ignored in v1
	default: // frame.OpClose
		return c.handleClose(payload)
	}
}

// handleClose parses a received Close payload, completes the handshake, and maps
// it to the permanent read error. Validation precedence (RFC 6455 §5.5.1): the
// payload length rule, then close-code validity, then reason UTF-8. An empty
// payload is "no status" (1005) and is a clean close. A length-1 payload, an
// invalid code, or a non-UTF-8 reason is a protocol error (close 1002). A valid
// close is echoed back with the same code and no reason (if we have not already
// sent a Close) and surfaced as a *closeError so CloseStatus reports the code.
func (c *Conn) handleClose(payload []byte) error {
	code, reason, perr := frame.ParseClose(payload)
	if perr == frame.ErrClosePayloadLength {
		// A 1-byte payload cannot hold the 2-byte status code (§5.5.1): treat as
		// a protocol error and fail with 1002.
		return c.failProtocol("invalid close frame payload length")
	}
	// Code-first precedence: a payload with BOTH a bad code and a bad reason
	// reports the bad code. ParseClose checks reason UTF-8 before returning the
	// code, so re-read the (always-present once length ≥2) code first.
	if len(payload) >= 2 {
		if cc := int(binary.BigEndian.Uint16(payload[:2])); !frame.IsValidReceivedCloseCode(cc) {
			return c.failProtocol("invalid close code")
		}
	}
	if perr == frame.ErrCloseReasonUTF8 {
		return c.failProtocol("invalid UTF-8 in close reason")
	}
	// Valid close. Echo the same code with no reason if we have not closed yet
	// (RFC 6455 §5.5.1 close handshake); errCloseSent from a prior close is the
	// expected "already echoed" case and is swallowed.
	if !c.closeSent {
		_ = c.writeControl(frame.OpClose, formatClose(StatusCode(code), ""))
	}
	return c.fatalReadError(&closeError{code: StatusCode(code), reason: string(reason)})
}

// beginMessage discards any unconsumed bytes of the previous message,
// invalidates outstanding reader handles, and advances to the first data frame
// of the next message, consuming interleaved control frames along the way.
func (c *Conn) beginMessage() (MessageType, error) {
	if c.br == nil {
		// An Engine-delivered Conn has no reader: it is write-only and the Engine
		// surfaces inbound messages through Handler.Handle (H2). Fail loud instead
		// of dereferencing the nil reader.
		return 0, errEngineRead
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	c.readerGen++ // a retained stale reader handle now reads io.EOF forever
	// Clear the previous message's decompression-delivery state. readCompressed is
	// set afresh by advanceFrame when the next first frame is accepted; readInflated
	// is dropped so the next compressed message inflates into a fresh slice (the
	// previous one stays owned by whoever a prior read handed it to). readCompBuf
	// keeps its capacity for reuse.
	c.readCompressed = false
	c.readInflateDone = false
	c.readInflated = nil
	c.readInflatedPos = 0
	for c.readMsgType != 0 {
		if c.readRemaining > 0 {
			if err := c.discard(c.readRemaining); err != nil {
				return 0, err
			}
			c.readRemaining = 0
		}
		if c.readFinal {
			c.readMsgType = 0
			break
		}
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	for c.readMsgType == 0 {
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	return c.readMsgType, nil
}

// discard skips n payload bytes of the current frame without unmasking or
// validating them (bufio.Reader.Discard never allocates).
func (c *Conn) discard(n int64) error {
	for n > 0 {
		chunk := n
		if chunk > 1<<30 {
			chunk = 1 << 30
		}
		if _, err := c.br.Discard(int(chunk)); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
		n -= chunk
	}
	return nil
}

// NextReader returns the next data message as a streaming io.Reader. There is at
// most one open reader per connection; calling NextReader (or ReadMessage)
// discards any unconsumed previous message. The reader streams the payload
// across fragments without buffering the whole message, so multi-megabyte
// messages cost no extra memory. Errors are permanent: once a read returns a
// non-nil error every later read returns the same error.
func (c *Conn) NextReader() (MessageType, io.Reader, error) {
	mt, err := c.beginMessage()
	if err != nil {
		return 0, nil, err
	}
	// The handle is the only allocation of a steady-state read: the heavy reader
	// state stays conn-owned and the per-message handle is what makes a retained
	// stale reader read io.EOF instead of aliasing the next message.
	return mt, &messageReader{c: c, gen: c.readerGen}, nil
}

// messageReader is the per-message handle returned by NextReader.
type messageReader struct {
	c   *Conn
	gen uint64
}

// Read streams the message payload across fragments, consuming interleaved
// control frames at fragment boundaries, unmasking in place (mask offset
// threaded across partial reads), and feeding text bytes to the incremental
// UTF-8 validator so an invalid byte fails on the Read that delivers it, before
// message end (RFC 6455 §8.1, fail-fast). It returns io.EOF at message end,
// which for a text message also requires the UTF-8 stream to finish on a
// code-point boundary.
func (r *messageReader) Read(p []byte) (int, error) {
	c := r.c
	if r.gen != c.readerGen {
		return 0, io.EOF // a later NextReader/ReadMessage owns the connection now
	}
	if c.readMsgType == 0 {
		return 0, io.EOF // this message was fully consumed
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readCompressed {
		// Compressed message: the whole body is inflated once and streamed from
		// readInflated. The per-frame streaming/UTF-8 loop below operates on raw
		// payload bytes, which for a compressed message are the COMPRESSED bytes
		// and must not be delivered or UTF-8-validated directly.
		return c.readInflatedRead(p)
	}
	for {
		if c.readRemaining == 0 {
			if c.readFinal {
				if c.readMsgType == Text && !c.readUTF8.Done() {
					// Truncated multi-byte sequence at message end (§8.1).
					_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
					return 0, c.fatalReadError(errInvalidUTF8)
				}
				c.readMsgType = 0
				return 0, io.EOF
			}
			if err := c.advanceFrame(); err != nil {
				return 0, err
			}
			continue
		}
		if len(p) == 0 {
			return 0, nil
		}
		if int64(len(p)) > c.readRemaining {
			p = p[:c.readRemaining]
		}
		n, err := c.br.Read(p)
		if n > 0 {
			if c.readMasked {
				c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, p[:n])
			}
			c.readRemaining -= int64(n)
			if c.readMsgType == Text && !c.readUTF8.Feed(p[:n]) {
				_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
				return n, c.fatalReadError(errInvalidUTF8)
			}
		}
		if err != nil {
			// readRemaining > 0 here, so a transport io.EOF is truncation, not a
			// clean message end: map it, never return bare io.EOF.
			return n, c.fatalReadError(mapReadErr(err))
		}
		return n, nil
	}
}

// maxReadAheadAlloc caps how many bytes of a frame's CLAIMED length ReadMessage
// allocates ahead of actual arrival: a 14-byte header may claim up to 2^63-1
// payload bytes, so trusting the claim up front is a remote OOM. Memory is
// committed only as data arrives beyond this floor.
const maxReadAheadAlloc = 64 << 10

// ReadMessage reads the next data message in full into a fresh, caller-owned
// slice by draining NextReader. It is a convenience wrapper over NextReader for
// callers that want the whole message at once; an empty message yields a
// non-nil zero-length slice. On a mid-message error it returns the partial
// payload received so far alongside the error.
func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	mt, r, err := c.NextReader()
	if err != nil {
		return 0, nil, err
	}
	// Size the initial buffer from the first frame's claimed length, capped so a
	// hostile length cannot pre-allocate; grow geometrically (bounded by bytes
	// that can still arrive) as real bytes arrive.
	ahead := c.readRemaining
	if ahead > maxReadAheadAlloc {
		ahead = maxReadAheadAlloc
	}
	buf := make([]byte, 0, ahead)
	for {
		if len(buf) == cap(buf) {
			// Hint the grower with the current frame's unread payload so the
			// geometric step is clamped DOWN to what can actually still arrive
			// (len(buf)+knownRemaining), never up. The hint is trusted ONLY on the
			// FINAL frame: there readRemaining is the whole message's remaining, so
			// the buffer is sized exactly. On a non-final fragment readRemaining is
			// just that fragment's tail — clamping to it would grow the buffer one
			// fragment at a time (realloc+copy per fragment, O(n^2)), so pass none and
			// let the geometric step amortize. A compressed message's readRemaining
			// counts COMPRESSED input bytes (not decompressed output), so it is never
			// a valid hint either.
			var knownRemaining int64
			if c.readFinal && !c.readCompressed {
				knownRemaining = c.readRemaining
			}
			buf = growReadBuf(buf, knownRemaining)
		}
		n, rerr := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if rerr == io.EOF {
			return mt, buf, nil
		}
		if rerr != nil {
			return mt, buf, rerr
		}
	}
}

// growReadBuf grows a full ReadMessage buffer geometrically (factor 8 from a
// small floor) so reallocation is amortized O(n) with far fewer copies than
// doubling. knownRemaining is the unread payload the reader still owes for the
// current frame:
//
//   - When it is known (> 0), `total = len + knownRemaining` is the current
//     frame's full size. Once the geometric step reaches that total the capacity
//     is sized to exactly total+1 — clamped DOWN from the 8x ceiling (so a hostile
//     frame-length claim can never inflate allocation past bytes that actually
//     arrived), with the +1 spare byte holding the message-end EOF probe read so
//     the whole buffer is never reallocated+copied one final time after it fills.
//   - When it is unknown (== 0, e.g. between fragments of a multi-frame message,
//     or a compressed message whose readRemaining counts compressed input) it
//     falls back to plain DOUBLING, so the greedy 8x can never over-allocate where
//     there is no declared remaining to clamp against.
func growReadBuf(buf []byte, knownRemaining int64) []byte {
	factor := 8
	if knownRemaining <= 0 {
		factor = 2
	}
	n := cap(buf) * factor
	if n < 512 {
		n = 512
	}
	if knownRemaining > 0 {
		if total := int64(len(buf)) + knownRemaining; int64(n) >= total {
			n = int(total) + 1
		}
	}
	grown := make([]byte, len(buf), n)
	copy(grown, buf)
	return grown
}
