package ws

// Micro-benchmarks for the maws hot paths. These are stdlib-only (the main
// module stays dependency-free) and live in package ws so they can build *Conn
// values directly over in-memory transports.
//
// Measurement model:
//   - Write and Read/NextReader benchmarks run over an in-memory transport
//     (nopConn discards writes; loopReader replays a pre-built frame stream),
//     so the reported ns/op, B/op and allocs/op isolate the LIBRARY's framing,
//     masking and buffer-management cost from kernel syscall time. This is what
//     the pprof hotspot pass (DELIVERABLE 4) profiles.
//   - The echo round-trip benchmark uses a REAL loopback TCP pair so it
//     includes the full end-to-end cost (two syscalls per direction, client
//     masking + server unmasking) and reports throughput as round-trips/sec
//     (derive: 1e9 / ns-per-op).
//
// Message-type choice: WriteMessage benchmarks Text (the framing cost is
// identical to Binary on the write path — the server never validates outbound
// payloads). Read/NextReader/Echo benchmark Binary so the number reflects pure
// frame decode + in-place unmask + copy, WITHOUT the incremental UTF-8
// validation a Text read additionally pays (measured separately would only add
// noise to the cross-size comparison).

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
)

// benchSizes are the payload sizes (bytes) exercised by the write/read
// micro-benchmarks: a tiny control-ish frame, a typical small message, a
// mid-size message, and a large multi-buffer message.
var benchSizes = []int{64, 1024, 16384, 262144}

// echoSizes are the sizes for the round-trip benchmark; the 256 KiB case is
// dropped because a synchronous request/response loop over loopback at that
// size measures the kernel socket buffer, not the library.
var echoSizes = []int{64, 1024, 16384}

// benchReadBufSize matches the 4096-byte buffer net/http hands the hijacked
// connection, so the read benchmarks see the same refill cadence a real server
// does by default.
const benchReadBufSize = 4096

// nopConn is an in-memory net.Conn whose Write discards (a perfectly fast
// "discarding peer") and whose Read reports EOF. Deadlines are no-ops. It lets
// a write benchmark exercise the full framing path with zero transport cost.
type nopConn struct{}

func (nopConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (nopConn) Write(p []byte) (int, error)      { return len(p), nil }
func (nopConn) Close() error                     { return nil }
func (nopConn) LocalAddr() net.Addr              { return nopAddr{} }
func (nopConn) RemoteAddr() net.Addr             { return nopAddr{} }
func (nopConn) SetDeadline(time.Time) error      { return nil }
func (nopConn) SetReadDeadline(time.Time) error  { return nil }
func (nopConn) SetWriteDeadline(time.Time) error { return nil }

type nopAddr struct{}

func (nopAddr) Network() string { return "nop" }
func (nopAddr) String() string  { return "nop" }

// loopReader replays data forever, so a read benchmark can pull an endless
// stream of identical pre-built frames. A single Read never spans the wrap
// boundary, so frame boundaries are preserved exactly.
type loopReader struct {
	data []byte
	pos  int
}

func (r *loopReader) Read(p []byte) (int, error) {
	if r.pos == len(r.data) {
		r.pos = 0
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

// makePayload returns a deterministic size-byte payload. The content is
// irrelevant to the Binary framing path (no validation), so a cheap pattern is
// fine.
func makePayload(size int) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(i)
	}
	return p
}

// makeCompressible returns a size-byte payload that deflates well (a repeated
// human-readable pattern), so the compression benchmarks measure a realistic
// deflate cost rather than the pathological incompressible-random case.
func makeCompressible(size int) []byte {
	pat := []byte("the quick brown fox jumps over the lazy dog 0123456789 ")
	out := make([]byte, 0, size)
	for len(out) < size {
		out = append(out, pat...)
	}
	return out[:size]
}

// newWriteConn builds a server-role *Conn whose writes are discarded.
func newWriteConn(compression bool) *Conn {
	return newConn(nopConn{}, bufio.NewReaderSize(nopConn{}, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    compression,
	})
}

// newReadConn builds a server-role *Conn that reads an endless replay of the
// given pre-built (masked, client-direction) frame stream.
func newReadConn(frameStream []byte) *Conn {
	lr := &loopReader{data: frameStream}
	return newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
	})
}

// BenchmarkWriteMessage measures a server writing one complete Text message per
// op to a discarding peer. SetBytes reports MB/s of payload framed.
func BenchmarkWriteMessage(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			c := newWriteConn(false)
			data := makePayload(size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := c.WriteMessage(Text, data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkWriteMessageCompress measures the permessage-deflate write path:
// each op deflates a compressible payload and frames it as one RSV1 message.
func BenchmarkWriteMessageCompress(b *testing.B) {
	for _, size := range []int{1024, 16384} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			c := newWriteConn(true)
			data := makeCompressible(size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := c.WriteMessage(Binary, data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkReadMessage measures a server reading and fully materializing one
// masked Binary message per op via the ReadMessage convenience wrapper.
func BenchmarkReadMessage(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			stream := frameBytes(true, frame.OpBinary, true, makePayload(size))
			c := newReadConn(stream)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _, err := c.ReadMessage()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkNextReader measures the streaming read path: NextReader plus a drain
// into a reused scratch buffer (no per-op result allocation), isolating the
// reader-handle + frame-decode + unmask cost.
func BenchmarkNextReader(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			stream := frameBytes(true, frame.OpBinary, true, makePayload(size))
			c := newReadConn(stream)
			scratch := make([]byte, 32<<10)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, r, err := c.NextReader()
				if err != nil {
					b.Fatal(err)
				}
				for {
					_, rerr := r.Read(scratch)
					if rerr == io.EOF {
						break
					}
					if rerr != nil {
						b.Fatal(rerr)
					}
				}
			}
		})
	}
}

// benchLoopback returns a connected (server, client) *Conn pair over a real
// loopback TCP socket. The server is server-role (unmasks reads); the client is
// client-role (masks writes), so the round trip exercises masking both ways.
func benchLoopback(b *testing.B) (*Conn, *Conn, func()) {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := ln.Accept()
		ch <- res{c, err}
	}()
	cc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatalf("dial: %v", err)
	}
	r := <-ch
	if r.err != nil {
		b.Fatalf("accept: %v", r.err)
	}
	sc := r.c
	server := newConn(sc, bufio.NewReaderSize(sc, benchReadBufSize), true, connOpts{maxMessageSize: defaultMaxMessageSize})
	client := newConn(cc, bufio.NewReaderSize(cc, benchReadBufSize), false, connOpts{maxMessageSize: defaultMaxMessageSize})
	cleanup := func() { _ = sc.Close(); _ = cc.Close() }
	return server, client, cleanup
}

// benchLoopbackCompress is benchLoopback with permessage-deflate negotiated on
// both ends.
func benchLoopbackCompress(b *testing.B) (*Conn, *Conn, func()) {
	b.Helper()
	server, client, cleanup := benchLoopback(b)
	server.enableCompression()
	client.enableCompression()
	return server, client, cleanup
}

// BenchmarkEchoRoundtrip measures full request/response latency: the client
// writes a masked Binary message and reads the server's echo back, over real
// loopback TCP. Throughput in round-trips/sec is 1e9 / ns-per-op.
func BenchmarkEchoRoundtrip(b *testing.B) {
	for _, size := range echoSizes {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			server, client, cleanup := benchLoopback(b)
			defer cleanup()
			go echoLoop(server)
			data := makePayload(size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := client.WriteMessage(Binary, data); err != nil {
					b.Fatal(err)
				}
				_, got, err := client.ReadMessage()
				if err != nil {
					b.Fatal(err)
				}
				if len(got) != size {
					b.Fatalf("echo len = %d, want %d", len(got), size)
				}
			}
			b.StopTimer()
			_ = client.Close(StatusNormalClosure, "")
		})
	}
}

// BenchmarkEchoRoundtripCompress is the echo round trip with permessage-deflate
// on both ends: every message is deflated by the sender and inflated by the
// receiver in both directions.
func BenchmarkEchoRoundtripCompress(b *testing.B) {
	for _, size := range echoSizes {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			server, client, cleanup := benchLoopbackCompress(b)
			defer cleanup()
			go echoLoop(server)
			data := makeCompressible(size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := client.WriteMessage(Binary, data); err != nil {
					b.Fatal(err)
				}
				_, got, err := client.ReadMessage()
				if err != nil {
					b.Fatal(err)
				}
				if !bytes.Equal(got, data) {
					b.Fatalf("echo mismatch at size %d", size)
				}
			}
			b.StopTimer()
			_ = client.Close(StatusNormalClosure, "")
		})
	}
}
