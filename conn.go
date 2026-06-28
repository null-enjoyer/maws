package maws

import (
	"bufio"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/utf8x"
)

// defaultWriteBufferSize is the write buffer size used when the caller does not
// configure one explicitly.
const defaultWriteBufferSize = 4096

// defaultMaxMessageSize is the default per-message read limit (32 MiB).
const defaultMaxMessageSize = 32 << 20

// errCloseSent is returned by write paths after a close frame has already been
// sent on the connection; it is treated as a benign, idempotent condition.
var errCloseSent = errors.New("ws: close frame already sent")

// ErrControlTooLong is returned when a control frame payload exceeds the 125-byte
// limit imposed by RFC 6455.
var ErrControlTooLong = errors.New("ws: control frame payload exceeds 125 bytes")

// peakBufThreshold is the capacity above which a reusable plaintext buffer is
// released back to the GC instead of being retained between messages.
const peakBufThreshold = 64 << 10

// compressedPeakBufThreshold is the equivalent of peakBufThreshold for buffers
// that hold compressed data, which legitimately grow larger.
const compressedPeakBufThreshold = 128 << 10

// shrinkPeak resets b to zero length for reuse, but discards it entirely (returns
// nil) when its capacity grew past peakBufThreshold so a single oversized message
// does not pin a large allocation for the life of the connection.
func shrinkPeak(b []byte) []byte {
	if cap(b) > peakBufThreshold {
		return nil
	}
	return b[:0]
}

// shrinkPeakComp behaves like shrinkPeak but applies the larger
// compressedPeakBufThreshold appropriate for compression buffers.
func shrinkPeakComp(b []byte) []byte {
	if cap(b) > compressedPeakBufThreshold {
		return nil
	}
	return b[:0]
}

// connOpts carries the negotiated and configured parameters used to construct a
// Conn after a successful handshake.
type connOpts struct {
	subprotocol     string           // negotiated subprotocol, or "" if none
	writeBufferSize int              // size of the outgoing frame buffer; <=0 means default
	maxMessageSize  int64            // per-message read limit in bytes
	compression     bool             // whether permessage-deflate was negotiated
	flateFactory    pmd.FlateFactory // factory for flate readers/writers (pooled)
}

// Conn is a single full-duplex WebSocket connection over an established net.Conn.
//
// The write path is serialized by an internal mutex, so control writes (close,
// ping, pong) are safe to issue concurrently with a streaming writer. The read
// path is single-goroutine: a caller must not read from the connection from more
// than one goroutine at a time.
type Conn struct {
	conn        net.Conn // underlying transport
	isServer    bool     // true on the server side; clients must mask outgoing frames
	subprotocol string   // negotiated subprotocol, or "" if none

	mu sync.Mutex // serializes all writes to conn

	writeErr  error // sticky write error; once set, all further writes fail
	closeSent bool  // set once a close frame has been written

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

	writeCompRef *[]byte // pooled buffer currently borrowed for compression output, returned to the pool when done

	// rd holds the pull-mode read machinery and is nil on connections whose
	// reads are driven externally (the Linux Engine parses frames itself via a
	// proto.Parser and never reads through Conn). Keeping it behind a pointer
	// spares every Engine connection the ~800 bytes of read state below. The
	// embedded fields are promoted, so the read path (read.go, compress.go)
	// addresses them as c.readErr, c.br, etc.; those paths run only after a
	// nil-rd guard (see beginMessage), so the promotion never dereferences nil.
	*connRead
}

// wscratchSize is the capacity of Conn.wscratch, the inline buffer the write
// path uses to frame a control frame's header or a tiny data message without
// touching the buffer pool. It only needs to cover a max-size frame header plus
// a small payload; larger payloads are framed through the pool.
const wscratchSize = 64

// connRead is the per-connection pull-mode read state: the buffered reader plus
// every frame- and message-level decode field and scratch buffer used by Conn's
// own read path (read.go and the read half of compress.go). It is allocated only
// for connections that read through Conn (clients, Conn-driven servers, and the
// portable goroutine-per-conn Engine); the Linux epoll Engine leaves it nil.
type connRead struct {
	br *bufio.Reader // buffered reader over conn, owning any bytes already read past the handshake

	readDeflate bool // peer may send compressed messages (negotiated)

	readCompressed  bool   // current inbound message carried RSV1 (compressed)
	readCompBuf     []byte // accumulates raw compressed payload before inflation
	readInflated    []byte // decompressed payload bytes
	readInflatedPos int    // consumer read offset into readInflated
	readInflateDone bool   // inflation for the current message has completed

	readErr       error           // sticky read error; once set, all further reads fail
	readFinal     bool            // current frame has the FIN bit set
	readRemaining int64           // unread payload bytes left in the current frame
	readMasked    bool            // current frame is masked (always true for frames from a client)
	readMaskKey   [4]byte         // mask key for the current frame
	readMaskPos   int             // rotating index into readMaskKey for unmasking
	readMsgType   MessageType     // type (text/binary) of the message being read
	readerGen     uint64          // generation stamp invalidating stale streaming Readers
	readLimit     int64           // per-message size limit enforced while reading
	readMsgCount  int64           // bytes accumulated for the current message, checked against readLimit
	readPeakHint  int             // largest data-message payload actually delivered on this conn; presizes ReadMessage (bounded by readLimit)
	readUTF8      utf8x.Validator // incremental UTF-8 validator for text messages

	readHeaderBuf  [frame.MaxHeaderSize]byte     // scratch for reading a frame header
	readControlBuf [frame.MaxControlPayload]byte // scratch for reading a control frame payload

	// wvec is a stable two-element backing array for the server's vectored
	// write fallback (writeDataFrameLocked). net.Buffers.WriteTo consumes the
	// slice it is given, so a fresh net.Buffers header (wbufs) is rebuilt over
	// this fixed array on each call, keeping the large-message write path
	// 0-alloc. wbufs holds that header in this heap-resident struct rather than
	// in a stack local: WriteTo takes the address of its receiver and leaks it
	// into an interface method (the buffersWriter fast path), which would force
	// a stack temporary to escape and cost one alloc per call; a field address
	// is already on the heap, so no allocation occurs. Both live here (not on
	// Conn) so they never grow the lean Conn footprint: connRead is allocated
	// only for pull-mode/maws-Conn, exactly the connections that take this path;
	// Engine conns (nil connRead) use writeFrame instead.
	wvec  [2][]byte
	wbufs net.Buffers
}

// newConn builds a Conn around an already-upgraded transport and its buffered
// reader. Client connections seed a ChaCha8 source for masking keys; if the
// system CSPRNG is unavailable this panics, since unmasked client frames would
// violate the protocol. Compression state is initialized when negotiated.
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
	// A nil reader marks an Engine-driven connection that never reads through
	// Conn; only the pull-mode path allocates the cold read state.
	if br != nil {
		c.connRead = &connRead{
			br:        br,
			readLimit: opts.maxMessageSize,
		}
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
// none was selected.
func (c *Conn) Subprotocol() string { return c.subprotocol }

// NetConn returns the underlying network connection. Reading from or writing to
// it directly bypasses framing and corrupts the WebSocket stream; it is intended
// for deadline control and inspection only.
func (c *Conn) NetConn() net.Conn { return c.conn }

// SetReadDeadline sets the read deadline on the underlying connection.
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// SetWriteDeadline sets the write deadline on the underlying connection.
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// SetReadLimit sets the maximum accepted size, in bytes, of a single inbound
// message. A non-positive limit disables the check. It is a no-op on
// Engine-driven connections, whose read limit lives on the Engine's parser.
func (c *Conn) SetReadLimit(limit int64) {
	if c.connRead == nil {
		return
	}
	c.readLimit = limit
}

// Close sends a close frame with the given status code and reason and returns
// once it has been written. It is idempotent: a redundant close after one has
// already been sent reports no error.
func (c *Conn) Close(code StatusCode, reason string) error {
	err := c.writeControl(frame.OpClose, formatClose(code, reason))
	if err == errCloseSent {
		return nil
	}
	return err
}

// CloseNow closes the underlying transport immediately without sending a close
// frame, aborting any in-flight reads or writes.
func (c *Conn) CloseNow() error { return c.conn.Close() }

// lock acquires the write mutex serializing access to the outgoing stream.
func (c *Conn) lock() { c.mu.Lock() }

// unlock releases the write mutex.
func (c *Conn) unlock() { c.mu.Unlock() }

// checkWritable reports why a write cannot proceed: a prior sticky write error,
// or errCloseSent if a close frame has already gone out. It returns nil when
// further writes are allowed. Callers must hold the write mutex.
func (c *Conn) checkWritable() error {
	if c.writeErr != nil {
		return c.writeErr
	}
	if c.closeSent {
		return errCloseSent
	}
	return nil
}

// write sends p to the underlying connection, recording the first failure as the
// sticky writeErr so subsequent writes fail fast. Callers must hold the write
// mutex.
func (c *Conn) write(p []byte) error {
	if _, err := c.conn.Write(p); err != nil {
		c.writeErr = err
		return err
	}
	return nil
}

// newMaskKey derives a fresh 4-byte masking key from a single draw of the
// per-connection ChaCha8 source. Only valid on client connections.
func (c *Conn) newMaskKey() [4]byte {
	n := c.maskRNG.Uint64()
	return [4]byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
}

// writeControl encodes and sends a single control frame (close, ping, or pong)
// with the given payload. It rejects payloads longer than 125 bytes, masks the
// payload on client connections, and marks the connection closed after a close
// frame. The whole operation holds the write mutex so it cannot interleave with
// a data frame.
func (c *Conn) writeControl(op frame.Opcode, data []byte) error {
	if len(data) > frame.MaxControlPayload {
		return ErrControlTooLong
	}
	c.lock()
	defer c.unlock()
	if err := c.checkWritable(); err != nil {
		return err
	}
	h := frame.Header{FIN: true, Opcode: op, Length: int64(len(data))}
	if !c.isServer {
		h.Masked = true
		h.MaskKey = c.newMaskKey()
	}
	// The header is right-aligned to end at MaxHeaderSize and the payload begins
	// at MaxHeaderSize, so [start:MaxHeaderSize+len] is a single contiguous frame
	// regardless of the variable header length.
	start, err := encodeHeaderInto(c.controlBuf[:], h)
	if err != nil {
		return err
	}
	copy(c.controlBuf[frame.MaxHeaderSize:], data)
	if !c.isServer {
		frame.Mask(h.MaskKey, 0, c.controlBuf[frame.MaxHeaderSize:frame.MaxHeaderSize+len(data)])
	}
	if err := c.write(c.controlBuf[start : frame.MaxHeaderSize+len(data)]); err != nil {
		return err
	}
	if op == frame.OpClose {
		c.closeSent = true
	}
	return nil
}

// formatClose builds the payload of a close frame: a big-endian status code
// followed by the optional UTF-8 reason. The 1005 "no status received"
// pseudo-code is never sent on the wire, so it produces an empty payload.
func formatClose(code StatusCode, reason string) []byte {
	if code == statusNoStatusReceived {
		return nil
	}
	buf := make([]byte, 2+len(reason))
	binary.BigEndian.PutUint16(buf, uint16(code))
	copy(buf[2:], reason)
	return buf
}
