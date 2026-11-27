package maws

import (
	"bufio"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

const defaultWriteBufferSize = 4096

// defaultMaxMessageSize is the default per-message read limit (32 MiB)
const defaultMaxMessageSize = 32 << 20

// defaultMaxCompressedMessageSize bounds buffered compressed input (64 MiB)
const defaultMaxCompressedMessageSize = 64 << 20

var errCloseSent = errors.New("ws: close frame already sent")

// ErrControlTooLong is returned when a control frame payload exceeds the RFC 6455
// 125-byte limit
var ErrControlTooLong = errors.New("ws: control frame payload exceeds 125 bytes")

// ErrInvalidCloseCode is returned by Close when the status code may not be sent on
// the wire (see frame.IsValidSentCloseCode)
var ErrInvalidCloseCode = errors.New("ws: invalid close status code")

// maxCloseReason is the largest close reason that fits with the 2-byte status code
// inside the 125-byte control-frame limit
const maxCloseReason = frame.MaxControlPayload - 2

// peakBufThreshold is the capacity above which a reusable plaintext buffer is
// released to the GC, so one oversized message does not pin a large allocation for
// the connection's life
const peakBufThreshold = 64 << 10

const compressedPeakBufThreshold = 128 << 10

func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

// connOpts carries the parameters used to construct a Conn after a handshake
type connOpts struct {
	subprotocol              string           // negotiated subprotocol, or "" if none
	writeBufferSize          int              // outgoing frame buffer size, <=0 means default
	maxMessageSize           int64            // decoded message limit in bytes
	maxCompressedMessageSize int64            // compressed payload budget in bytes
	compression              bool             // whether permessage-deflate was negotiated
	flateFactory             pmd.FlateFactory // factory for pooled flate writers
}

// Conn is a full-duplex WebSocket connection
//
// Blocking connections allow one reader at a time and serialize writes.
// Control writes may run concurrently with a streaming writer. Coordinate
// [Conn.NextWriter] lifetimes with other message writes.
// Keep reading to process ping, pong and close frames. An observed read error
// is terminal. A transport write error, including a timeout, is also terminal:
// later writes return it even if the write deadline changes.
// Use [Conn.CloseNow] to release the transport when finished.
//
// [Engine] connections deliver messages through [Handler] instead of read
// methods. They are write-only and reject per-connection deadlines.
type Conn struct {
	conn        net.Conn // underlying transport
	isServer    bool     // true on the server side, so clients mask outgoing frames
	subprotocol string   // negotiated subprotocol, or "" if none

	mu sync.Mutex // serializes all writes to conn

	writeErr error // sticky write error, once set all further writes fail
	// closeSent blocks subsequent frames once sending a close begins. Atomic so the engine's
	// off-loop bypass (queuePong / queueClose) observes it lock-free without c.mu.
	// Every other access stays under c.mu
	closeSent       atomic.Bool
	transportClosed atomic.Bool // CloseNow was called, even if a writer still holds mu
	control         atomic.Pointer[controlState]

	writeBuf        []byte // staging buffer for outgoing data-message frames
	writeBufferSize int    // configured capacity target for writeBuf

	controlBuf [frame.MaxHeaderSize + frame.MaxControlPayload]byte // scratch for encoding one control frame (header + payload)

	wscratch [wscratchSize]byte // small scratch buffer reused by the write path

	writerGen  uint64 // generation stamp invalidating stale streaming Writers
	writerOpen bool
	writerOp   frame.Opcode // opcode of the in-progress streamed message
	writerPos  int          // number of buffered payload bytes pending flush in writeBuf

	maskRNG *rand.ChaCha8 // masking-key source, seeded once per client connection (nil on servers)

	writeDeflate           bool // we may send compressed messages (negotiated)
	enableWriteCompression bool // run-time toggle gating outgoing compression
	compressionLevel       int  // flate level applied to outgoing messages

	flatePool *pmd.Pool // codec pool resolved once from the configured flate factory

	writeCompBuf   []byte  // compression output buffer for whole-message writes
	writerCompBuf  []byte  // plaintext accumulated by the compressed streaming writer
	writerCompRef  *[]byte // pooled plaintext, returned when the writer completes
	writerCompHint int     // previous body size, capped at the mid pool maximum
	writerCompress bool    // whether the in-progress streamed message is being compressed

	writeCompRef *[]byte // pooled buffer borrowed for compression output, returned when done

	// connRead is nil on Engine-driven connections (the Linux Engine parses frames
	// itself and never reads through Conn), sparing them the read state. Promoted
	// fields are only touched after a nil guard (see beginMessage)
	*connRead
}

// wscratchSize covers a max-size frame header plus a small payload. Larger
// payloads are framed through the pool
const wscratchSize = 64

// connRead is the per-connection pull-mode read state, allocated only for
// connections that read through Conn (clients and Conn-driven servers). The
// epoll Engine drives the push-mode parser instead and leaves it nil
type connRead struct {
	br *bufio.Reader // buffered reader over conn, owning any bytes already read past the handshake

	readDeflate bool // peer may send compressed messages (negotiated)

	readCompressed  bool   // current inbound message carried RSV1 (compressed)
	readCompBuf     []byte // accumulates raw compressed payload before inflation
	readInflated    []byte // decompressed payload bytes
	readInflatedPos int    // consumer read offset into readInflated
	readInflateDone bool   // inflation for the current message has completed

	// Pooled backing for the two per-message deflate buffers, plus size hints that
	// presize them. Without a hint both restart the growth ladder every message,
	// costing about twice the message size in fresh allocations
	readCompRef      *[]byte // pooled buffer borrowed for readCompBuf, returned after inflation
	readCompHint     int     // recent compressed sizes (pool.DecayHint), presizes readCompBuf when fragmented
	readInflatedRef  *[]byte // pooled buffer borrowed for readInflated, returned at end of message
	readInflatedHint int     // recent inflated sizes (pool.DecayHint), presizes the inflate destination

	readErr             error           // sticky read error, once set all further reads fail
	readFinal           bool            // current frame has the FIN bit set
	readRemaining       int64           // unread payload bytes left in the current frame
	readMasked          bool            // current frame is masked (always true for frames from a client)
	readMaskKey         [4]byte         // mask key for the current frame
	readMaskPos         int             // rotating index into readMaskKey for unmasking
	readMsgType         MessageType     // type (text/binary) of the message being read
	readerGen           uint64          // generation stamp invalidating stale streaming Readers
	readLimit           atomic.Int64    // decoded message limit, mutable from another goroutine
	compressedReadLimit atomic.Int64    // compressed payload budget, independent of readLimit
	readMsgCount        int64           // declared payload bytes for the current message
	readPeakHint        int             // largest data-message payload delivered on this conn, presizes ReadMessage (bounded by readLimit)
	readUTF8            utf8x.Validator // incremental UTF-8 validator for text messages

	readHeaderBuf  [frame.MaxHeaderSize]byte     // scratch for reading a frame header
	readControlBuf [frame.MaxControlPayload]byte // scratch for reading a control frame payload

	// wvec/wbufs back the server's vectored write fallback. net.Buffers.WriteTo
	// consumes its slice, so wbufs is rebuilt over the fixed wvec array each call to
	// stay 0-alloc. wbufs lives in this heap struct because WriteTo leaks its
	// receiver address into an interface method, which would otherwise force a stack
	// temporary to escape and cost one alloc per call
	wvec  [2][]byte
	wbufs net.Buffers
}

// newConn builds a Conn around an already-upgraded transport and its buffered
// reader. A nil br marks an Engine-driven connection that never reads through
// Conn. Client connections seed a ChaCha8 masking source, panicking if the
// system CSPRNG is unavailable (unmasked client frames violate the protocol)
func newConn(nc net.Conn, br *bufio.Reader, isServer bool, opts connOpts) *Conn {
	wbs := opts.writeBufferSize
	if wbs <= 0 {
		wbs = defaultWriteBufferSize
	}
	c := &Conn{
		conn:            nc,
		isServer:        isServer,
		subprotocol:     opts.subprotocol,
		writeBufferSize: wbs,
		flatePool:       pmd.PoolFor(opts.flateFactory),
	}
	if br != nil {
		c.connRead = &connRead{br: br}
		c.readLimit.Store(opts.maxMessageSize)
		compressedLimit := opts.maxCompressedMessageSize
		if compressedLimit <= 0 {
			compressedLimit = defaultMaxCompressedMessageSize
		}
		c.compressedReadLimit.Store(compressedLimit)
	}
	if !isServer {
		var seed [32]byte
		if _, err := cryptorand.Read(seed[:]); err != nil {
			panic("ws: cannot seed masking source: " + err.Error())
		}
		c.maskRNG = rand.NewChaCha8(seed)
	}
	if opts.compression {
		c.enableCompression()
	}
	return c
}

// Subprotocol returns the subprotocol negotiated during the handshake, or "" if
// none was selected
func (c *Conn) Subprotocol() string { return c.subprotocol }

// NetConn returns the underlying network connection. Reading from or writing to
// it directly bypasses framing and corrupts the WebSocket stream. It is intended
// for deadline control and inspection on blocking connections. Engine connections
// return a transport view with the same read and deadline restrictions as Conn.
func (c *Conn) NetConn() net.Conn {
	// c.conn may be a prefixConn wrapping buffered post-handshake bytes for the
	// framing reader. Unwrap it so callers see the real transport
	if pc, ok := c.conn.(*prefixConn); ok {
		return pc.Conn
	}
	return c.conn
}

// SetReadDeadline sets the read deadline on a blocking connection. Engine
// connections reject deadlines
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// SetWriteDeadline sets the write deadline on a blocking connection without
// clearing terminal write errors. Engine connections reject deadlines.
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// SetReadLimit sets the maximum accepted size, in bytes, of a single inbound
// message after decompression. A non-positive limit disables this check without
// changing the compressed-input budget. It is a no-op on Engine connections,
// whose read limit lives on the Engine's parser.
func (c *Conn) SetReadLimit(limit int64) {
	if c.connRead == nil {
		return
	}
	c.readLimit.Store(limit)
}

// SetCompressedReadLimit sets the maximum compressed payload bytes buffered for
// one inbound message, excluding frame headers and control frames. A non-positive
// limit disables this budget. It does not change the decompressed-size limit.
// Limits are checked at frame headers and while collecting compressed data.
// It is a no-op on Engine connections, whose limits are fixed at upgrade.
func (c *Conn) SetCompressedReadLimit(limit int64) {
	if c.connRead == nil {
		return
	}
	c.compressedReadLimit.Store(limit)
}

// Close sends a close frame with the given status code and reason. On an Engine
// connection it returns after queue admission, without waiting for a socket flush.
// It does not wait for the peer's reply or close the transport. Use [Conn.CloseNow] for
// transport teardown. An invalid status code is rejected with
// [ErrInvalidCloseCode] before anything reaches the wire. A reason longer than 123
// bytes is truncated on a UTF-8 rune boundary so it plus the 2-byte code fits the
// 125-byte control-frame limit
func (c *Conn) Close(code StatusCode, reason string) error {
	if code != statusNoStatusReceived && !frame.IsValidSentCloseCode(int(code)) {
		return ErrInvalidCloseCode
	}
	err := c.writeControl(frame.OpClose, formatClose(code, reason))
	if err == errCloseSent {
		return nil
	}
	return err
}

// CloseNow closes a blocking connection immediately without sending a close
// frame. On an Engine connection it schedules teardown on the owning event loop
// without waiting for HandleClose
func (c *Conn) CloseNow() error {
	c.transportClosed.Store(true)
	c.stopControl()
	err := c.conn.Close()
	// A custom compressor may still hold the write lock after transport close
	if c.mu.TryLock() {
		c.abortWriterLocked()
		c.unlock()
	}
	return err
}

func (c *Conn) lock() { c.mu.Lock() }

func (c *Conn) unlock() { c.mu.Unlock() }

// checkWritable reports terminal write state while the write mutex is held
func (c *Conn) checkWritable() error {
	if c.writeErr != nil {
		return c.writeErr
	}
	if c.transportClosed.Load() {
		return net.ErrClosed
	}
	if c.closeSent.Load() {
		return errCloseSent
	}
	return nil
}

// write sends p, recording the first failure as the sticky writeErr. Callers
// must hold the write mutex
func (c *Conn) write(p []byte) error {
	if _, err := c.conn.Write(p); err != nil {
		c.writeErr = err
		c.stopControl()
		c.abortWriterLocked()
		return err
	}
	return nil
}

// newMaskKey draws a fresh 4-byte masking key from the ChaCha8 source. Client
// connections only
func (c *Conn) newMaskKey() [4]byte {
	n := c.maskRNG.Uint64()
	return [4]byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
}

// writeControl encodes and sends one control frame (close, ping, or pong),
// rejecting payloads over 125 bytes and masking on client connections. It holds
// the write mutex so it cannot interleave with a data frame
func (c *Conn) writeControl(op frame.Opcode, data []byte) error {
	if len(data) > frame.MaxControlPayload {
		return ErrControlTooLong
	}
	c.lock()
	defer c.unlock()
	return c.writeControlLocked(op, data)
}

// writeControlLocked is writeControl's body once the write mutex is held. The
// caller has bounded data to MaxControlPayload. Holding the mutex across encode
// and write keeps a control frame from interleaving with a data frame
func (c *Conn) writeControlLocked(op frame.Opcode, data []byte) error {
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}
	// Header is right-aligned to end at MaxHeaderSize where the payload begins, so
	// [start:MaxHeaderSize+len] is one contiguous frame
	start, err := encodeHeaderInto(c.controlBuf[:], h)
	if err != nil {
		return err
	}
	copy(c.controlBuf[frame.MaxHeaderSize:], data)
	if !c.isServer {
		frame.Mask(h.MaskKey, 0, c.controlBuf[frame.MaxHeaderSize:frame.MaxHeaderSize+len(data)])
	}
	// Set before the write so the engine's lock-free bypass (queuePong /
	// queueClose, which read closeSent under wmu) never sees a close reach the
	// outbound queue while closeSent still reads false. checkWritable checks
	// writeErr first, so a failed write is still surfaced
	if op == frame.OpClose {
		c.closeSent.Store(true)
		c.stopControl()
		c.abortWriterLocked()
	}
	if err := c.write(c.controlBuf[start : frame.MaxHeaderSize+len(data)]); err != nil {
		return err
	}
	return nil
}

// formatClose builds a close-frame payload: big-endian status code plus optional
// reason. The 1005 pseudo-code is never sent, so it produces an empty payload. A
// reason that would push the payload past the control-frame limit is truncated on
// a UTF-8 rune boundary
func formatClose(code StatusCode, reason string) []byte {
	if code == statusNoStatusReceived {
		return nil
	}
	// RFC 6455 5.5.1 requires the reason be valid UTF-8. Coerce a caller reason
	// that is not, dropping invalid byte sequences, before truncation, which
	// assumes valid UTF-8
	if !utf8.ValidString(reason) {
		reason = strings.ToValidUTF8(reason, "")
	}
	reason = truncateCloseReason(reason)
	buf := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(buf, uint16(code))
	copy(buf[2:], reason)
	return buf
}

// truncateCloseReason caps reason at maxCloseReason bytes, backing off to a UTF-8
// rune boundary so a valid-UTF-8 reason is never split mid-rune
func truncateCloseReason(reason string) string {
	if len(reason) <= maxCloseReason {
		return reason
	}
	end := maxCloseReason
	// reason[end] is the first excluded byte, and while it is a continuation byte
	// (0x80-0xBF) the cut lands inside a multi-byte rune, so step back
	for end > 0 && reason[end]&0xC0 == 0x80 {
		end--
	}
	return reason[:end]
}
