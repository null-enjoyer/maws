package maws

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
)

var (
	errPreparedInvalid = errors.New("ws: invalid prepared message")
	errPreparedClient  = errors.New("ws: prepared messages are server-only")
)

// preparedDeflateSlots bounds the compressed frames one message caches
const preparedDeflateSlots = 4

// PreparedMessage is a data message framed once for many server connections.
// [NewPreparedMessage] copies the payload, so later changes to the caller's
// slice do not affect it. It is immutable and safe for concurrent use.
//
// Every server connection writes the same uncompressed frame. With
// permessage-deflate, the compressed frame is built on first use for each
// [FlateFactory] value and compression level and cached in the message for up
// to four such configurations. Server connections always negotiate
// no_context_takeover with the full window, so the output does not depend on
// the connection. A failed compression is not cached. Factories that are not
// comparable, and configurations beyond the cache, compress on every write.
//
// Connections writing the same message with the same configuration wait for
// its one compression while holding their write locks. The compressor must
// finish in memory without blocking and must not write to connections.
type PreparedMessage struct {
	op    frame.Opcode
	frame []byte // FIN server frame: header and a private copy of the payload
	hlen  int

	mu    sync.Mutex // guards slot claims
	slots [preparedDeflateSlots]preparedSlot
}

// deflateKey names everything the compressed bytes depend on besides the payload
type deflateKey struct {
	pool  *pmd.Pool
	level int
}

type preparedSlot struct {
	key     deflateKey // set once under PreparedMessage.mu
	claimed bool
	fill    sync.Mutex // one compression per key at a time
	out     atomic.Pointer[preparedDeflate]
}

type preparedDeflate struct {
	key   deflateKey
	frame []byte // nil when compression does not shrink the payload
}

// NewPreparedMessage copies data into a new [PreparedMessage] of the given type
func NewPreparedMessage(typ MessageType, data []byte) (*PreparedMessage, error) {
	op, err := dataOpcode(typ)
	if err != nil {
		return nil, err
	}
	f, hlen, err := buildServerFrame(op, data, false)
	if err != nil {
		return nil, err
	}
	return &PreparedMessage{op: op, frame: f, hlen: hlen}, nil
}

// buildServerFrame returns an unmasked FIN frame in exactly sized storage
func buildServerFrame(op frame.Opcode, payload []byte, rsv1 bool) ([]byte, int, error) {
	var hdr [frame.MaxHeaderSize]byte
	n, err := frame.EncodeHeader(hdr[:], frame.Header{FIN: true, RSV1: rsv1, Opcode: op, Length: int64(len(payload))})
	if err != nil {
		return nil, 0, err
	}
	f := make([]byte, n+len(payload))
	copy(f, hdr[:n])
	copy(f[n:], payload)
	return f, n, nil
}

func (m *PreparedMessage) payload() []byte { return m.frame[m.hlen:] }

// WritePreparedMessage writes m as [Conn.WriteMessage] would write its type and
// payload, with the same ordering, open-writer, deadline, close and queue-limit
// behavior. It does not retain m. Client connections reject it, since every
// client frame needs its own mask.
func (c *Conn) WritePreparedMessage(m *PreparedMessage) error {
	if m == nil || m.frame == nil {
		return errPreparedInvalid
	}
	if !c.isServer {
		return errPreparedClient
	}
	c.lock()
	defer c.unlock()
	if err := c.closeOpenWriterLocked(); err != nil {
		return err
	}
	if err := c.checkWritable(); err != nil {
		return err
	}
	f := m.frame
	if c.shouldCompressData(m.op, len(f)-m.hlen) {
		df, cached, err := m.deflated(c)
		if err != nil {
			return err
		}
		if !cached {
			return c.writeMessageLocked(m.op, m.payload())
		}
		if df != nil {
			f = df
		}
		// Compression may have outlasted a concurrent close
		if err := c.checkWritable(); err != nil {
			return err
		}
	}
	return c.write(f)
}

// deflated returns the cached compressed frame for c's codec and level, nil to
// send the raw frame, or cached false when c must compress for itself. The
// caller holds c's write lock, whose compression scratch it borrows.
func (m *PreparedMessage) deflated(c *Conn) (f []byte, cached bool, err error) {
	if !c.flatePool.Shared() {
		return nil, false, nil
	}
	k := deflateKey{pool: c.flatePool, level: c.compressionLevel}
	for i := range m.slots {
		if d := m.slots[i].out.Load(); d != nil && d.key == k {
			return d.frame, true, nil
		}
	}
	s := m.claim(k)
	if s == nil {
		return nil, false, nil
	}
	s.fill.Lock()
	defer s.fill.Unlock()
	if d := s.out.Load(); d != nil {
		return d.frame, true, nil
	}
	src := m.payload()
	comp, err := c.compress(src)
	if err != nil {
		return nil, false, err
	}
	// Same skip as WriteMessage: output that did not shrink is sent raw
	if len(comp) < len(src) {
		f, _, err = buildServerFrame(m.op, comp, true)
	}
	c.releaseWriteComp()
	if err != nil {
		return nil, false, err
	}
	s.out.Store(&preparedDeflate{key: k, frame: f})
	return f, true, nil
}

// claim returns the slot owned by k, claiming a free one, or nil when all
// slots belong to other keys
func (m *PreparedMessage) claim(k deflateKey) *preparedSlot {
	m.mu.Lock()
	defer m.mu.Unlock()
	var free *preparedSlot
	for i := range m.slots {
		s := &m.slots[i]
		if s.claimed {
			if s.key == k {
				return s
			}
		} else if free == nil {
			free = s
		}
	}
	if free != nil {
		free.claimed = true
		free.key = k
	}
	return free
}
