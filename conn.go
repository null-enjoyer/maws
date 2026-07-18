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

var errCloseSent = errors.New("ws: close frame already sent")

// ErrControlTooLong is returned when a control frame payload exceeds the 125-byte
// limit imposed by RFC 6455
var ErrControlTooLong = errors.New("ws: control frame payload exceeds 125 bytes")

// ErrInvalidCloseCode is returned by Close when the status code is not one that
// may be sent on the wire (see frame.IsValidSentCloseCode)
var ErrInvalidCloseCode = errors.New("ws: invalid close status code")

// maxCloseReason is the largest close-frame reason that fits alongside the 2-byte
// status code within the 125-byte control-frame limit
const maxCloseReason = frame.MaxControlPayload - 2

// peakBufThreshold is the capacity above which a reusable plaintext buffer is
// released to the GC instead of retained, so one oversized message does not pin a
// large allocation for the connection's life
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
	subprotocol     string           // negotiated subprotocol, or "" if none
	writeBufferSize int              // size of the outgoing frame buffer; <=0 means default
	maxMessageSize  int64            // per-message read limit in bytes
	compression     bool             // whether permessage-deflate was negotiated
	flateFactory    pmd.FlateFactory // factory for flate readers/writers (pooled)
}

// Conn is a single full-duplex WebSocket connection over an established net.Conn
//
// The write path is mutex-serialized, so control writes (close, ping, pong) are
// safe to issue concurrently with a streaming writer. The read path is
// single-goroutine: do not read from more than one goroutine at a time
type Conn struct {
	conn        net.Conn // underlying transport
	isServer    bool     // true on the server side; clients must mask outgoing frames
	subprotocol string   // negotiated subprotocol, or "" if none

	mu sync.Mutex // serializes all writes to conn

	writeErr error // sticky write error; once set, all further writes fail
	// closeSent is set once a close frame has been written. Atomic so the engine's
	// off-loop bypass (queuePong / queueClose) can observe it lock-free without
	// taking c.mu; every other access is still under c.mu
	closeSent atomic.Bool

	writeBuf        []byte // staging buffer for outgoing data-message frames
	writeBufferSize int    // configured capacity target for writeBuf

	controlBuf [frame.MaxHeaderSize + frame.MaxControlPayload]byte // scratch for encoding one control frame (header + payload)

	wscratch [wscratchSize]byte // small scratch buffer reused by the write path

	writerGen  uint64       // generation stamp invalidating stale streaming Writers
	writerOpen bool         // true while a streaming message writer is open
	writerOp   frame.Opcode // opcode of the in-progress streamed message
	writerPos  int          // number of buffered payload bytes pending flush in writeBuf

	maskRNG *rand.ChaCha8 // masking-key source, seeded once per client connection (nil on servers)

	writeDeflate           bool // we may send compressed messages (negotiated)
	enableWriteCompression bool // run-time toggle gating outgoing compression
	compressionLevel       int  // flate level applied to outgoing messages

	flateFactory pmd.FlateFactory // factory for pooled flate readers/writers

	writeCompBuf   []byte // compression output buffer for whole-message writes
	writerCompBuf  []byte // compression output buffer for the streaming writer
	writerCompress bool   // whether the in-progress streamed message is being compressed

	writeCompRef *[]byte // pooled buffer borrowed for compression output, returned when done

	// connRead is nil on Engine-driven connections (the Linux Engine parses frames
	// itself and never reads through Conn), sparing them the read state. Promoted
	// fields are only touched after a nil guard (see beginMessage)
	*connRead
}

// wscratchSize covers a max-size frame header plus a small payload; larger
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

	// Pooled backing for the two per-message deflate buffers, plus the size hints
	// that presize them. Without a hint both buffers would restart the growth
	// ladder on every message, which costs about twice the message size in fresh
	// allocations per message and scales with how poorly the payload compresses
	readCompRef      *[]byte // pooled buffer borrowed for readCompBuf, returned after inflation
	readCompHint     int     // previous message's compressed size, presizes readCompBuf when fragmented
	readInflatedRef  *[]byte // pooled buffer borrowed for readInflated, returned at end of message
	readInflatedHint int     // previous message's inflated size, presizes the inflate destination

	readErr       error           // sticky read error; once set, all further reads fail
	readFinal     bool            // current frame has the FIN bit set
	readRemaining int64           // unread payload bytes left in the current frame
	readMasked    bool            // current frame is masked (always true for frames from a client)
	readMaskKey   [4]byte         // mask key for the current frame
	readMaskPos   int             // rotating index into readMaskKey for unmasking
	readMsgType   MessageType     // type (text/binary) of the message being read
	readerGen     uint64          // generation stamp invalidating stale streaming Readers
	readLimit     atomic.Int64    // per-message read size limit, stored atomically since SetReadLimit may run on another goroutine
	readMsgCount  int64           // bytes accumulated for the current message, checked against readLimit
	readPeakHint  int             // largest data-message payload actually delivered on this conn; presizes ReadMessage (bounded by readLimit)
	readUTF8      utf8x.Validator // incremental UTF-8 validator for text messages

	readHeaderBuf  [frame.MaxHeaderSize]byte     // scratch for reading a frame header
	readControlBuf [frame.MaxControlPayload]byte // scratch for reading a control frame payload

	// wvec/wbufs back the server's vectored write fallback. net.Buffers.WriteTo
	// consumes its slice, so wbufs is rebuilt over the fixed wvec array each call
	// to stay 0-alloc; wbufs lives in this heap struct because WriteTo leaks its
	// receiver address into an interface method, which would otherwise force a
	// stack temporary to escape and cost one alloc per call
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
		flateFactory:    opts.flateFactory,
	}
	if br != nil {
		c.connRead = &connRead{br: br}
		c.readLimit.Store(opts.maxMessageSize)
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
// it directly bypasses framing and corrupts the WebSocket stream; it is intended
// for deadline control and inspection only
func (c *Conn) NetConn() net.Conn {
	// c.conn may be a prefixConn wrapping buffered post-handshake bytes for the
	// framing reader. Unwrap it so callers see the real transport
	if pc, ok := c.conn.(*prefixConn); ok {
		return pc.Conn
	}
	return c.conn
}

// SetReadDeadline sets the read deadline on the underlying connection
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// SetWriteDeadline sets the write deadline on the underlying connection
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// SetReadLimit sets the maximum accepted size, in bytes, of a single inbound
// message. A non-positive limit disables the check. It is a no-op on
// Engine-driven connections, whose read limit lives on the Engine's parser
func (c *Conn) SetReadLimit(limit int64) {
	if c.connRead == nil {
		return
	}
	c.readLimit.Store(limit)
}

// Close sends a close frame with the given status code and reason and returns
// once it has been written. It is idempotent: a redundant close after one has
// already been sent reports no error. An invalid status code is rejected with
// ErrInvalidCloseCode before anything reaches the wire. A reason longer than 123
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

// CloseNow closes the underlying transport immediately without sending a close
// frame, aborting any in-flight reads or writes
func (c *Conn) CloseNow() error { return c.conn.Close() }

func (c *Conn) lock() { c.mu.Lock() }

func (c *Conn) unlock() { c.mu.Unlock() }

// checkWritable returns the sticky write error, errCloseSent, or nil. Callers
// must hold the write mutex
func (c *Conn) checkWritable() error {
	if c.writeErr != nil {
		return c.writeErr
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
