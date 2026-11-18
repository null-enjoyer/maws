package maws

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
)

// deflateConnPair is connPair with permessage-deflate negotiated on both ends
func deflateConnPair(t *testing.T) (*Conn, *Conn) {
	t.Helper()
	s, c := tcpPair(t)
	server := newConn(s, bufio.NewReader(s), true, connOpts{maxMessageSize: defaultMaxMessageSize, compression: true})
	client := newConn(c, bufio.NewReader(c), false, connOpts{maxMessageSize: defaultMaxMessageSize, compression: true})
	t.Cleanup(func() { _ = s.Close(); _ = c.Close() })
	return server, client
}

// backingPtr identifies a slice's backing array without needing len > 0
func backingPtr(b []byte) *byte {
	if cap(b) == 0 {
		return nil
	}
	return &b[:1][0]
}

func TestReadMessageIntoRoundTrip(t *testing.T) {
	// 70000 spans several growReadBuf doublings and exceeds maxReadAheadAlloc
	sizes := []int{0, 1, 512, 4096, 70000}
	for _, typ := range []MessageType{Text, Binary} {
		server, client := connPair(t)
		payloads := make([][]byte, len(sizes))
		for i, size := range sizes {
			if typ == Text {
				payloads[i] = makeCompressible(size)
			} else {
				payloads[i] = makePayload(size)
			}
		}
		go func() {
			for _, p := range payloads {
				if err := client.WriteMessage(typ, p); err != nil {
					return
				}
			}
		}()
		buf := make([]byte, 0, 128<<10)
		base := backingPtr(buf)
		for i, want := range payloads {
			mt, data, err := server.ReadMessageInto(buf)
			if err != nil {
				t.Fatalf("type %d size %d: ReadMessageInto: %v", typ, sizes[i], err)
			}
			if mt != typ {
				t.Fatalf("type %d size %d: mt = %d", typ, sizes[i], mt)
			}
			if !bytes.Equal(data, want) {
				t.Fatalf("type %d size %d: payload mismatch (%d bytes)", typ, sizes[i], len(data))
			}
			// Capacity always suffices, so the payload must land in the reused backing array
			if backingPtr(data) != base {
				t.Errorf("type %d size %d: payload not written into the passed buffer", typ, sizes[i])
			}
			buf = data
		}
	}
}

func TestReadMessageIntoGrows(t *testing.T) {
	const size = 4096
	server, client := rawPair(t)
	payload := makePayload(size)
	writeFrame(t, client, true, frame.OpBinary, true, payload)

	buf := make([]byte, 0, 16)
	mt, data, err := server.ReadMessageInto(buf)
	if err != nil {
		t.Fatalf("ReadMessageInto: %v", err)
	}
	if mt != Binary || !bytes.Equal(data, payload) {
		t.Fatalf("got (%d, %d bytes), want (Binary, %d)", mt, len(data), size)
	}
	if cap(data) < size {
		t.Fatalf("cap(data) = %d, want >= %d", cap(data), size)
	}
	if backingPtr(data) == backingPtr(buf) {
		t.Error("undersized buffer was not replaced by a larger allocation")
	}
}

func TestReadMessageIntoDeflate(t *testing.T) {
	const size = 16 << 10
	payloads := [][]byte{makeCompressible(size), incompressible(size)}
	server, client := deflateConnPair(t)
	go func() {
		for _, p := range payloads {
			if err := client.WriteMessage(Binary, p); err != nil {
				return
			}
		}
	}()

	bufA := make([]byte, 0, size+1)
	_, dataA, err := server.ReadMessageInto(bufA)
	if err != nil {
		t.Fatalf("ReadMessageInto compressible: %v", err)
	}
	if !bytes.Equal(dataA, payloads[0]) {
		t.Fatalf("compressible payload mismatch (%d bytes)", len(dataA))
	}
	if backingPtr(dataA) != backingPtr(bufA) {
		t.Error("compressed payload not written into the passed buffer")
	}
	snap := append([]byte(nil), dataA...)

	_, dataB, err := server.ReadMessageInto(make([]byte, 0, size+1))
	if err != nil {
		t.Fatalf("ReadMessageInto incompressible: %v", err)
	}
	if !bytes.Equal(dataB, payloads[1]) {
		t.Fatalf("incompressible payload mismatch (%d bytes)", len(dataB))
	}
	// The first message's bytes are caller-owned: reading the next message must not touch them
	if !bytes.Equal(dataA, snap) {
		t.Error("earlier ReadMessageInto result changed after reading the next message")
	}
}

func TestReadMessageIntoInvalidUTF8(t *testing.T) {
	server, client := rawPair(t)
	cr := bufio.NewReader(client)

	writeFrame(t, client, true, frame.OpText, true, []byte{0xff, 0xfe})
	_, _, err := server.ReadMessageInto(make([]byte, 0, 64))
	if !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("err = %v, want errInvalidUTF8", err)
	}
	// The error is latched: every later read reports it
	if _, _, err := server.ReadMessageInto(nil); !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("second err = %v, want errInvalidUTF8", err)
	}
	assertCloseCode(t, cr, StatusInvalidPayload)
}

func TestReadMessageIntoSupersedesReader(t *testing.T) {
	server, client := rawPair(t)
	writeFrame(t, client, true, frame.OpText, true, []byte("first"))
	writeFrame(t, client, true, frame.OpText, true, []byte("second"))

	_, r, err := server.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	mt, data, err := server.ReadMessageInto(nil)
	if err != nil {
		t.Fatalf("ReadMessageInto: %v", err)
	}
	if mt != Text || string(data) != "second" {
		t.Fatalf("got (%d, %q), want (Text, second)", mt, data)
	}
	if n, rerr := r.Read(make([]byte, 8)); n != 0 || rerr != io.EOF {
		t.Fatalf("superseded reader Read = (%d, %v), want (0, io.EOF)", n, rerr)
	}
}

// deflateRawPair returns a compression-enabled server Conn and the raw client
// side of the transport for hand-crafted deflate frames
func deflateRawPair(t *testing.T) (*Conn, net.Conn) {
	t.Helper()
	s, c := tcpPair(t)
	server := newConn(s, bufio.NewReader(s), true, connOpts{maxMessageSize: defaultMaxMessageSize, compression: true})
	t.Cleanup(func() { _ = s.Close(); _ = c.Close() })
	return server, c
}

func TestReadMessageIntoNonZeroLenBuf(t *testing.T) {
	server, client := rawPair(t)
	payload := []byte("payload must land at index zero")
	writeFrame(t, client, true, frame.OpBinary, true, payload)

	// A buffer with stale length: the payload must overwrite from index 0, not
	// append after len
	buf := make([]byte, 10, 4096)
	for i := range buf {
		buf[i] = 0xEE
	}
	mt, data, err := server.ReadMessageInto(buf)
	if err != nil {
		t.Fatalf("ReadMessageInto: %v", err)
	}
	if mt != Binary || !bytes.Equal(data, payload) {
		t.Fatalf("got (%d, %q), want (Binary, %q)", mt, data, payload)
	}
	if backingPtr(data) != backingPtr(buf) {
		t.Error("payload not written into the passed buffer")
	}
}

func TestReadMessageIntoExactCap(t *testing.T) {
	const size = 32
	server, client := rawPair(t)
	payload := makePayload(size)
	writeFrame(t, client, true, frame.OpBinary, true, payload)

	// Exact capacity preserves caller storage through the message boundary
	buf := make([]byte, 0, size)
	mt, data, err := server.ReadMessageInto(buf)
	if err != nil {
		t.Fatalf("ReadMessageInto: %v", err)
	}
	if mt != Binary || !bytes.Equal(data, payload) {
		t.Fatalf("got (%d, %d bytes), want (Binary, %d)", mt, len(data), size)
	}
	if backingPtr(data) != backingPtr(buf) {
		t.Fatal("exact-capacity read replaced caller storage")
	}
}

func TestReadMessageIntoFragmented(t *testing.T) {
	cases := []struct {
		op frame.Opcode
		mt MessageType
	}{
		{frame.OpText, Text},
		{frame.OpBinary, Binary},
	}
	for _, tc := range cases {
		server, client := rawPair(t)
		payload := []byte("alpha beta gamma delta epsilon zeta eta theta")
		writeFrame(t, client, false, tc.op, true, payload[:10])
		writeFrame(t, client, false, frame.OpContinuation, true, payload[10:20])
		writeFrame(t, client, true, frame.OpContinuation, true, payload[20:])

		// Undersized on purpose so growth happens mid-message across frames
		mt, data, err := server.ReadMessageInto(make([]byte, 0, 8))
		if err != nil {
			t.Fatalf("op %d: ReadMessageInto: %v", tc.op, err)
		}
		if mt != tc.mt || !bytes.Equal(data, payload) {
			t.Fatalf("op %d: got (%d, %q), want (%d, %q)", tc.op, mt, data, tc.mt, payload)
		}
	}
}

func TestReadMessageIntoFragmentedDeflate(t *testing.T) {
	cases := []struct {
		op frame.Opcode
		mt MessageType
	}{
		{frame.OpText, Text},
		{frame.OpBinary, Binary},
	}
	src := makeCompressible(8 << 10)
	comp, err := pmd.PoolFor(nil).Compress(nil, src, defaultCompressionLevel)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	if len(comp) < 3 {
		t.Fatalf("compressed to %d bytes, cannot split across three frames", len(comp))
	}
	third := len(comp) / 3
	for _, tc := range cases {
		wire := cat(
			df{fin: false, rsv1: true, opcode: byte(tc.op), masked: true, payload: comp[:third]}.bytes(),
			df{fin: false, opcode: byte(frame.OpContinuation), masked: true, payload: comp[third : 2*third]}.bytes(),
			df{fin: true, opcode: byte(frame.OpContinuation), masked: true, payload: comp[2*third:]}.bytes(),
		)
		tr := &replayConn{rd: bytes.NewReader(wire)}
		c := newConn(tr, bufio.NewReader(tr), true, connOpts{maxMessageSize: defaultMaxMessageSize, compression: true})

		buf := make([]byte, 0, len(src)+1)
		mt, data, rerr := c.ReadMessageInto(buf)
		if rerr != nil {
			t.Fatalf("op %d: ReadMessageInto: %v", tc.op, rerr)
		}
		if mt != tc.mt || !bytes.Equal(data, src) {
			t.Fatalf("op %d: got (%d, %d bytes), want (%d, %d)", tc.op, mt, len(data), tc.mt, len(src))
		}
		if backingPtr(data) != backingPtr(buf) {
			t.Errorf("op %d: inflated payload not written into the passed buffer", tc.op)
		}
	}
}

func TestReadMessageIntoDeflateInvalidUTF8(t *testing.T) {
	server, client := deflateRawPair(t)
	cr := bufio.NewReader(client)

	comp, err := pmd.PoolFor(nil).Compress(nil, []byte{0xff, 0xfe}, defaultCompressionLevel)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	wire := df{fin: true, rsv1: true, opcode: byte(frame.OpText), masked: true, payload: comp}.bytes()
	if _, err := client.Write(wire); err != nil {
		t.Fatalf("write: %v", err)
	}

	if _, _, rerr := server.ReadMessageInto(make([]byte, 0, 64)); !errors.Is(rerr, errInvalidUTF8) {
		t.Fatalf("err = %v, want errInvalidUTF8", rerr)
	}
	if _, _, rerr := server.ReadMessageInto(nil); !errors.Is(rerr, errInvalidUTF8) {
		t.Fatalf("second err = %v, want errInvalidUTF8", rerr)
	}
	assertCloseCode(t, cr, StatusInvalidPayload)
}

func TestReadMessageIntoReadLimitMidMessage(t *testing.T) {
	const limit = 8 << 10
	c := newReadConnLimit(fragmentedStream(4*limit, 1<<10), limit)

	_, data, err := c.ReadMessageInto(make([]byte, 0, 64))
	if !errors.Is(err, errReadLimit) {
		t.Fatalf("err = %v, want errReadLimit", err)
	}
	// Growth tracks bytes actually delivered before the limit tripped, so the
	// buffer must not balloon past one doubling over the limit
	if cap(data) > 2*limit {
		t.Errorf("cap(data) = %d after mid-message limit error, want <= %d", cap(data), 2*limit)
	}
	if _, _, err := c.ReadMessageInto(nil); !errors.Is(err, errReadLimit) {
		t.Errorf("second err = %v, want latched errReadLimit", err)
	}
}

func TestReadMessageIntoAfterErrorPreservesBuf(t *testing.T) {
	server, client := rawPair(t)
	writeFrame(t, client, true, frame.OpText, true, []byte{0xff, 0xfe})
	if _, _, err := server.ReadMessageInto(nil); !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("err = %v, want errInvalidUTF8", err)
	}

	buf := make([]byte, 8, 64)
	for i := range buf {
		buf[i] = 0x5A
	}
	mt, data, err := server.ReadMessageInto(buf)
	if !errors.Is(err, errInvalidUTF8) {
		t.Fatalf("latched err = %v, want errInvalidUTF8", err)
	}
	if mt != 0 || data != nil {
		t.Fatalf("got (%d, %v) alongside the latched error, want (0, nil)", mt, data)
	}
	for i, b := range buf {
		if b != 0x5A {
			t.Fatalf("buf[%d] = %#x after failed ReadMessageInto, want 0x5a untouched", i, b)
		}
	}
}

func TestReadMessageIntoAfterPartialReaderRead(t *testing.T) {
	server, client := rawPair(t)
	// Fragmented text first message so the drain crosses a continuation frame
	// and still UTF-8 validates the abandoned remainder
	writeFrame(t, client, false, frame.OpText, true, []byte("hello "))
	writeFrame(t, client, true, frame.OpContinuation, true, []byte("world"))
	writeFrame(t, client, true, frame.OpBinary, true, []byte("next"))

	_, r, err := server.NextReader()
	if err != nil {
		t.Fatalf("NextReader: %v", err)
	}
	p := make([]byte, 3)
	if n, rerr := r.Read(p); n != 3 || rerr != nil {
		t.Fatalf("partial Read = (%d, %v), want (3, nil)", n, rerr)
	}

	mt, data, err := server.ReadMessageInto(nil)
	if err != nil {
		t.Fatalf("ReadMessageInto: %v", err)
	}
	if mt != Binary || string(data) != "next" {
		t.Fatalf("got (%d, %q), want (Binary, next)", mt, data)
	}
	if n, rerr := r.Read(p); n != 0 || rerr != io.EOF {
		t.Fatalf("superseded reader Read = (%d, %v), want (0, io.EOF)", n, rerr)
	}
}

// TestReadMessageIntoAllocs pins steady-state ReadMessageInto with a reused
// buffer to zero heap allocs per message on the raw (non-deflate) read path
func TestReadMessageIntoAllocs(t *testing.T) {
	for _, size := range []int{64, 1024, 16384, 262144} {
		stream := frameBytes(true, frame.OpBinary, true, makePayload(size))
		c := newReadConn(stream)
		buf := make([]byte, 0, size)
		assertAllocs(t, "ReadMessageInto/"+itoa(size), 0, func() {
			_, data, err := c.ReadMessageInto(buf)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) != size {
				t.Fatalf("len = %d, want %d", len(data), size)
			}
			buf = data
		})
	}
}

// TestReadMessageAllocs pins steady-state ReadMessage to one alloc per message
// (the presized payload buffer)
func TestReadMessageAllocs(t *testing.T) {
	for _, size := range []int{64, 1024, 16384, 262144} {
		stream := frameBytes(true, frame.OpBinary, true, makePayload(size))
		c := newReadConn(stream)
		assertAllocs(t, "ReadMessage/"+itoa(size), 1, func() {
			_, data, err := c.ReadMessage()
			if err != nil {
				t.Fatal(err)
			}
			if len(data) != size {
				t.Fatalf("len = %d, want %d", len(data), size)
			}
		})
	}
}
