package maws

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pool"
)

// Bit masks for the first two bytes of a WebSocket frame header.
const (
	frameFINBit   byte = 0x80 // FIN flag (high bit of byte 0): final fragment of a message
	frameMaskBit  byte = 0x80 // MASK flag (high bit of byte 1): payload is masked
	frameLen7Bits byte = 0x7f // 7-bit payload length field (low 7 bits of byte 1)
)

// Sentinel errors surfaced by the read path. Each is recorded as the
// connection's fatal read error and returned to callers from then on.
var (
	errReadLimit     = errors.New("ws: read limit exceeded")           // inbound message exceeded the configured read limit
	errInvalidUTF8   = errors.New("ws: invalid UTF-8 in text message") // text payload was not valid UTF-8
	errUnexpectedEOF = errors.New("ws: unexpected EOF")                // connection ended in the middle of a frame
	errEngineRead    = errors.New("ws: read methods are unavailable on an Engine connection; the Engine delivers messages to Handler.Handle")
)

// protocolError reports a WebSocket protocol violation detected while reading.
// It is delivered to the application as the connection's fatal read error.
type protocolError struct{ msg string } // msg is the human-readable reason for the violation

// Error implements error, tagging the reason as a protocol error.
func (e *protocolError) Error() string { return "ws: protocol error: " + e.msg }

// mapReadErr normalizes a low-level read error. io.EOF and io.ErrUnexpectedEOF
// both mean the stream ended mid-frame and are reported as errUnexpectedEOF; any
// other error is returned unchanged.
func mapReadErr(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return errUnexpectedEOF
	}
	return err
}

// fatalReadError records err as the connection's permanent read error if none is
// set yet and returns the stored error. This preserves the first failure: once
// set, every later read returns the same error.
func (c *Conn) fatalReadError(err error) error {
	if c.readErr == nil {
		c.readErr = err
	}
	return c.readErr
}

// failProtocol aborts the connection on a protocol violation: it sends a Close
// frame carrying StatusProtocolError and records a protocolError as fatal. The
// Close write error is ignored because the connection is already failing.
func (c *Conn) failProtocol(reason string) error {
	_ = c.writeControl(frame.OpClose, formatClose(StatusProtocolError, reason))
	return c.fatalReadError(&protocolError{msg: reason})
}

// advanceFrame reads and validates the next frame header and points the read
// state at that frame's payload. Control frames are processed inline (via
// handleControl) and do not disturb the in-progress data message. It enforces
// the protocol rules for RSV bits, opcodes, fragmentation, masking direction,
// and the per-message read limit, failing the connection on any violation.
func (c *Conn) advanceFrame() error {
	if _, err := io.ReadFull(c.br, c.readHeaderBuf[:2]); err != nil {
		return c.fatalReadError(mapReadErr(err))
	}
	b0, b1 := c.readHeaderBuf[0], c.readHeaderBuf[1]

	op := frame.Opcode(b0 & 0x0f)
	// RSV1 carries the permessage-deflate "compressed" flag and is only valid on
	// the first data frame of a message when deflate was negotiated. RSV2/RSV3
	// have no negotiated meaning and must never be set.
	rsv1OK := c.readDeflate && c.readMsgType == 0 && (op == frame.OpText || op == frame.OpBinary)
	if b0&(frame.RSV2Bit|frame.RSV3Bit) != 0 || (b0&frame.RSV1Bit != 0 && !rsv1OK) {
		return c.failProtocol("RSV bit set without negotiated extension")
	}
	masked := b1&frameMaskBit != 0
	// readMsgType is non-zero exactly while a data message is in progress, which
	// lets us reject misplaced continuation and data frames.
	switch {
	case op.IsReserved():
		return c.failProtocol("reserved opcode")
	case op.IsControl():
		// Control frames must not be fragmented and are length-bounded so they
		// fit the fixed control buffer.
		if b0&frameFINBit == 0 {
			return c.failProtocol("fragmented control frame")
		}
		if b1&frameLen7Bits > frame.MaxControlPayload {
			return c.failProtocol("control frame payload too long")
		}
	case op == frame.OpContinuation:
		// A continuation must extend an open message.
		if c.readMsgType == 0 {
			return c.failProtocol("unexpected continuation frame")
		}
	default:
		// A fresh Text/Binary frame must not arrive while one is unfinished.
		if c.readMsgType != 0 {
			return c.failProtocol("expected continuation frame")
		}
	}
	// Clients must mask every frame; servers must never mask. A mismatch with the
	// local role is a protocol violation.
	if masked != c.isServer {
		if c.isServer {
			return c.failProtocol("unmasked frame from client")
		}
		return c.failProtocol("masked frame from server")
	}

	// The two-byte prefix determines the full header length (extended length and
	// mask key); read the remaining header bytes before decoding.
	hdrEnd := frame.HeaderSize(b0, b1)
	if hdrEnd > 2 {
		if _, err := io.ReadFull(c.br, c.readHeaderBuf[2:hdrEnd]); err != nil {
			return c.fatalReadError(mapReadErr(err))
		}
	}
	h, _, err := frame.DecodeHeader(c.readHeaderBuf[:hdrEnd])
	if err != nil {
		return c.failProtocol("invalid frame length encoding")
	}

	if h.Opcode.IsControl() {
		return c.handleControl(h)
	}

	if h.Opcode == frame.OpContinuation {
		// Continuation: accumulate against the running message size.
		c.readMsgCount += h.Length
	} else {
		// Leading data frame: reset per-message state and latch the message type
		// and the compressed flag carried in RSV1.
		c.readMsgCount = h.Length
		c.readCompressed = h.RSV1
		if h.Opcode == frame.OpText {
			c.readMsgType = Text
			c.readUTF8.Reset()
		} else {
			c.readMsgType = Binary
		}
	}
	// Enforce the read limit on the cumulative (still-compressed) message size.
	if c.readLimit > 0 && c.readMsgCount > c.readLimit {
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

// handleControl reads a control frame's payload into the fixed control buffer
// and acts on it: it replies to Ping with a Pong echoing the payload, silently
// ignores Pong, and routes Close to handleClose. The payload is unmasked in
// place when present.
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
		_ = c.writeControl(frame.OpPong, payload)
		return nil
	case frame.OpPong:
		return nil
	default:
		return c.handleClose(payload)
	}
}

// handleClose validates a received Close frame, completes the closing handshake,
// and records the close as the connection's fatal read error. It rejects a
// malformed payload length, an invalid close code, or a non-UTF-8 reason as
// protocol violations; otherwise it echoes a Close back (unless one was already
// sent) and stores a closeError carrying the peer's code and reason.
func (c *Conn) handleClose(payload []byte) error {
	code, reason, perr := frame.ParseClose(payload)
	if perr == frame.ErrClosePayloadLength {
		return c.failProtocol("invalid close frame payload length")
	}
	if len(payload) >= 2 {
		if cc := int(binary.BigEndian.Uint16(payload[:2])); !frame.IsValidReceivedCloseCode(cc) {
			return c.failProtocol("invalid close code")
		}
	}
	if perr == frame.ErrCloseReasonUTF8 {
		return c.failProtocol("invalid UTF-8 in close reason")
	}
	if !c.closeSent {
		_ = c.writeControl(frame.OpClose, formatClose(StatusCode(code), ""))
	}
	return c.fatalReadError(&closeError{code: StatusCode(code), reason: string(reason)})
}

// beginMessage positions the reader at the start of the next data message and
// returns its type. It first drains any unread bytes of the current message
// (advancing across its remaining fragments), then reads frames until a data
// frame opens a new message; control frames seen along the way are handled
// transparently. It also bumps the reader generation, invalidating any reader
// previously returned by NextReader, and clears the decompression state. It
// fails with errEngineRead on Engine-managed connections, which deliver messages
// through the Handler instead.
func (c *Conn) beginMessage() (MessageType, error) {
	if c.connRead == nil {
		return 0, errEngineRead
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	c.readerGen++
	c.readCompressed = false
	c.readInflateDone = false
	c.readInflated = nil
	c.readInflatedPos = 0
	// Drain whatever remains of the previous, possibly fragmented, message.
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
	// Read frames until a data frame establishes the next message type.
	for c.readMsgType == 0 {
		if err := c.advanceFrame(); err != nil {
			return 0, err
		}
	}
	return c.readMsgType, nil
}

// discard skips n bytes of buffered input, splitting the request into chunks no
// larger than 1 GiB so the int argument to bufio.Reader.Discard never overflows.
// A read failure is recorded as fatal.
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

// NextReader advances to the next data message and returns its type along with
// an io.Reader that streams that message's payload (unmasked, and decompressed
// when permessage-deflate is in use). The reader is valid only until the next
// call to NextReader or ReadMessage; a superseded reader returns io.EOF.
func (c *Conn) NextReader() (MessageType, io.Reader, error) {
	mt, err := c.beginMessage()
	if err != nil {
		return 0, nil, err
	}
	return mt, &messageReader{c: c, gen: c.readerGen}, nil
}

// messageReader streams the payload of a single inbound data message. It holds
// no buffer of its own; reads pull directly from the owning connection and are
// gated by gen so a reader left over from an earlier message goes inert.
type messageReader struct {
	c   *Conn  // owning connection
	gen uint64 // reader generation; must equal c.readerGen for reads to proceed
}

// Read implements io.Reader for one message, returning io.EOF at the message
// boundary. It returns EOF immediately if this reader has been superseded by a
// newer message. Compressed messages are served from the inflate path; otherwise
// it streams raw frame payload, advancing across continuation frames, unmasking
// in place, and incrementally validating UTF-8 for text messages.
func (r *messageReader) Read(p []byte) (int, error) {
	c := r.c
	// A newer message has started: this reader is stale.
	if r.gen != c.readerGen {
		return 0, io.EOF
	}
	if c.readMsgType == 0 {
		return 0, io.EOF
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readCompressed {
		return c.readInflatedRead(p)
	}
	for {
		if c.readRemaining == 0 {
			if c.readFinal {
				// End of message: a text message must end on a complete UTF-8
				// sequence boundary.
				if c.readMsgType == Text && !c.readUTF8.Done() {
					_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
					return 0, c.fatalReadError(errInvalidUTF8)
				}
				c.readMsgType = 0
				return 0, io.EOF
			}
			// More fragments follow: pull the next frame header and continue.
			if err := c.advanceFrame(); err != nil {
				return 0, err
			}
			continue
		}
		if len(p) == 0 {
			return 0, nil
		}
		// Never read past the current frame's payload into the next header.
		if int64(len(p)) > c.readRemaining {
			p = p[:c.readRemaining]
		}
		n, err := c.br.Read(p)
		if n > 0 {
			if c.readMasked {
				// Unmask in place; readMaskPos carries the rolling key offset
				// across reads within the same frame.
				c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, p[:n])
			}
			c.readRemaining -= int64(n)
			if c.readMsgType == Text && !c.readUTF8.Feed(p[:n]) {
				_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
				return n, c.fatalReadError(errInvalidUTF8)
			}
		}
		if err != nil {
			return n, c.fatalReadError(mapReadErr(err))
		}
		return n, nil
	}
}

// WriteTo implements io.WriterTo for one message: it drains the remaining
// payload into w without an intermediate copy buffer, so io.Copy dispatches
// here instead of allocating its own 32 KiB scratch per message. It mirrors
// Read's semantics exactly: a stale or already-finished reader reports (0, nil)
// (message end is not an error for a WriterTo), read failures are recorded via
// fatalReadError, text payloads are UTF-8-validated chunk by chunk, and the
// per-message read limit is enforced by advanceFrame as fragments arrive.
// Buffered bytes are served straight out of bufio's buffer (unmasked in place,
// then discarded); large frames beyond the buffer stream through a pooled
// scratch, preserving the syscall shape of a Read with a large caller buffer.
func (r *messageReader) WriteTo(w io.Writer) (int64, error) {
	c := r.c
	// A newer message has started: this reader is stale.
	if r.gen != c.readerGen {
		return 0, nil
	}
	if c.readMsgType == 0 {
		return 0, nil
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	if c.readCompressed {
		return c.writeInflatedTo(w, r.gen)
	}
	var total int64
	for {
		// Re-validate staleness every iteration: w.Write is user code and may
		// re-enter the connection (NextReader), superseding this reader
		// mid-drain; continuing would splice the new message into the old sink.
		if r.gen != c.readerGen {
			return total, nil
		}
		if c.readRemaining == 0 {
			if c.readFinal {
				// End of message: a text message must end on a complete UTF-8
				// sequence boundary.
				if c.readMsgType == Text && !c.readUTF8.Done() {
					_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
					return total, c.fatalReadError(errInvalidUTF8)
				}
				c.readMsgType = 0
				return total, nil
			}
			// More fragments follow: pull the next frame header and continue.
			if err := c.advanceFrame(); err != nil {
				return total, err
			}
			continue
		}
		if c.br.Buffered() == 0 && c.readRemaining >= int64(c.br.Size()) {
			// Large frame, empty buffer: bufio would bypass its buffer for a
			// same-size Read, so stream through a pooled scratch instead of
			// forcing everything through the (smaller) peek path below.
			n, err := c.writeScratchTo(w, r.gen)
			total += n
			if err != nil {
				return total, err
			}
			continue
		}
		// Serve directly from bufio's buffer: peek (filling if empty), unmask in
		// place, discard exactly the processed bytes, then write.
		if c.br.Buffered() == 0 {
			if _, err := c.br.Peek(1); err != nil {
				return total, c.fatalReadError(mapReadErr(err))
			}
		}
		n := c.br.Buffered()
		// Never read past the current frame's payload into the next header.
		if int64(n) > c.readRemaining {
			n = int(c.readRemaining)
		}
		chunk, _ := c.br.Peek(n)
		nw, err := c.writeChunkTo(w, chunk, n)
		total += int64(nw)
		if err != nil {
			return total, err
		}
	}
}

// writeScratchTo streams the current frame's payload from the underlying reader
// into w through a pooled scratch buffer, looping while the bufio buffer stays
// empty and at least a buffer's worth of the frame remains (the condition under
// which bufio reads into the caller's buffer directly, skipping its own). Each
// read is capped at readRemaining so it never swallows the next frame header.
// The loop also stops once gen goes stale: w.Write may re-enter the connection
// and supersede the draining reader.
func (c *Conn) writeScratchTo(w io.Writer, gen uint64) (int64, error) {
	scratch := pool.Get(32 << 10)
	defer pool.Put(scratch)
	var total int64
	for gen == c.readerGen && c.br.Buffered() == 0 && c.readRemaining >= int64(c.br.Size()) {
		buf := *scratch
		if int64(len(buf)) > c.readRemaining {
			buf = buf[:c.readRemaining]
		}
		n, rerr := c.br.Read(buf)
		if n > 0 {
			nw, werr := c.writeChunkTo(w, buf[:n], 0)
			total += int64(nw)
			if werr != nil {
				if rerr != nil {
					_ = c.fatalReadError(mapReadErr(rerr))
				}
				return total, werr
			}
		}
		if rerr != nil {
			return total, c.fatalReadError(mapReadErr(rerr))
		}
	}
	return total, nil
}

// writeChunkTo unmasks, validates, and forwards one frame-payload chunk to w.
// The frame counters advance — and, when chunk is peeked from bufio, discard
// is dropped from its buffer — BEFORE the write: w.Write is user code that may
// fail, panic, or re-enter the connection, and by then the chunk must already
// count as consumed everywhere, or a resumed Read would re-unmask it and a
// re-entrant NextReader would drain the wrong byte window. Discarding
// already-buffered bytes never refills, so the peeked chunk stays valid for
// the write. An invalid text chunk is still written before the error is
// reported (Read likewise hands the caller the bytes alongside the error), but
// it poisons the connection first; a destination write error takes precedence
// in the return, matching io.Copy.
func (c *Conn) writeChunkTo(w io.Writer, chunk []byte, discard int) (int, error) {
	if c.readMasked {
		// Unmask in place; readMaskPos carries the rolling key offset across
		// chunks within the same frame.
		c.readMaskPos = frame.Mask(c.readMaskKey, c.readMaskPos, chunk)
	}
	c.readRemaining -= int64(len(chunk))
	var utf8Err error
	if c.readMsgType == Text && !c.readUTF8.Feed(chunk) {
		_ = c.writeControl(frame.OpClose, formatClose(StatusInvalidPayload, "invalid UTF-8"))
		utf8Err = c.fatalReadError(errInvalidUTF8)
	}
	if discard > 0 {
		_, _ = c.br.Discard(discard)
	}
	nw, werr := w.Write(chunk)
	if werr == nil && nw != len(chunk) {
		werr = io.ErrShortWrite
	}
	if werr != nil {
		return nw, werr
	}
	return nw, utf8Err
}

// maxReadAheadAlloc caps the buffer pre-allocated by ReadMessage from the first
// frame's advertised length, so a peer cannot force a huge up-front allocation by
// announcing an enormous frame.
const maxReadAheadAlloc = 64 << 10

// ReadMessage reads the next data message in full and returns its type and
// payload in a newly allocated slice. It is a convenience wrapper over
// NextReader that grows its buffer as the message streams in.
func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	mt, r, err := c.NextReader()
	if err != nil {
		return 0, nil, err
	}
	// Pre-size the result buffer in a single allocation, from two lower bounds:
	//
	//   - readRemaining: the opening frame's announced length. This is UNPROVEN —
	//     a peer can announce a huge first frame without sending it — so it is
	//     capped at maxReadAheadAlloc (64 KiB) to bound the up-front allocation.
	//
	//   - readPeakHint: the largest payload this conn has ACTUALLY delivered on a
	//     prior message. It is PROVEN (the peer already streamed that many bytes,
	//     within readLimit) so it may presize up to readLimit. For fragmented
	//     traffic the announced length is only the first ~4 KiB fragment, so
	//     without the hint the buffer would climb the growReadBuf doubling ladder
	//     (64 KiB -> ... -> 512 KiB for a 256 KiB message); the hint collapses
	//     steady same-size traffic to one exact-size allocation.
	//
	// DoS safety: the hint is consulted only when a read limit is configured
	// (readLimit > 0) and is clamped to readLimit, so the presize can never exceed
	// the configured ceiling and only grows for conns that have genuinely received
	// large messages. When readLimit <= 0 (no limit) the hint is NOT used — an
	// unlimited conn must not be exposed to a large presize — and behavior falls
	// back to the old min(readRemaining, maxReadAheadAlloc).
	ahead := c.readRemaining
	if ahead > maxReadAheadAlloc {
		ahead = maxReadAheadAlloc
	}
	if c.readLimit > 0 && c.readPeakHint > 0 {
		hint := int64(c.readPeakHint)
		if hint > c.readLimit {
			hint = c.readLimit
		}
		// +1 spare byte so the terminating zero-length EOF read is taken via
		// r.Read (which returns io.EOF at the boundary) instead of tripping the
		// len==cap growth check and forcing a reallocation.
		if hint+1 > ahead {
			ahead = hint + 1
		}
	}
	buf := make([]byte, 0, ahead)
	for {
		if len(buf) == cap(buf) {
			// The exact remaining size is only knowable for a single,
			// uncompressed final frame; otherwise grow speculatively.
			var knownRemaining int64
			if c.readFinal && !c.readCompressed {
				knownRemaining = c.readRemaining
			}
			buf = growReadBuf(buf, knownRemaining)
		}
		n, rerr := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if rerr == io.EOF {
			// Learn the peak delivered payload size so the next same-size message
			// presizes in one allocation. len(buf) counts bytes the peer actually
			// delivered, so the hint only ever reflects proven sizes — an attacker
			// cannot inflate the presize without first sending that many bytes.
			if len(buf) > c.readPeakHint {
				c.readPeakHint = len(buf)
			}
			return mt, buf, nil
		}
		if rerr != nil {
			return mt, buf, rerr
		}
	}
}

// growReadBuf returns a copy of buf with larger capacity. When the remaining
// byte count is known (knownRemaining > 0) it grows directly to the known final
// size in one step (len(buf)+knownRemaining plus one spare byte, so the separate
// EOF-returning read — which arrives after readRemaining hits 0 — fits without a
// further growth); otherwise it doubles (2x). Growth is floored at 512 bytes to
// avoid a flurry of tiny early reallocations.
func growReadBuf(buf []byte, knownRemaining int64) []byte {
	var n int
	if knownRemaining > 0 {
		// Grow straight to the exact final size. knownRemaining is the frame's
		// announced length, already bounded by the connection read limit during
		// frame parsing, so this stays DoS-safe (growth only happens after bytes
		// have actually been read). Compute in int64 and clamp to the platform
		// int max to guard against overflow on 32-bit builds.
		total := int64(len(buf)) + knownRemaining + 1
		if total > maxReadBufCap {
			total = maxReadBufCap
		}
		n = int(total)
	} else {
		n = cap(buf) * 2
		if n < 512 {
			n = 512
		}
	}
	grown := make([]byte, len(buf), n)
	copy(grown, buf)
	return grown
}

// maxReadBufCap is the largest capacity growReadBuf can request, i.e. the
// largest value representable by int on this platform. It bounds the int64 size
// arithmetic before the conversion back to int.
const maxReadBufCap = int64(^uint(0) >> 1)
