package maws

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

var benchSizes = []int{64, 1024, 16384, 262144}

var echoSizes = []int{64, 1024, 16384}

const benchReadBufSize = 4096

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

func makePayload(size int) []byte {
	p := make([]byte, size)
	for i := range p {
		p[i] = byte(i)
	}
	return p
}

func makeCompressible(size int) []byte {
	pat := []byte("the quick brown fox jumps over the lazy dog 0123456789 ")
	out := make([]byte, 0, size)
	for len(out) < size {
		out = append(out, pat...)
	}
	return out[:size]
}

func newWriteConn(compression bool) *Conn {
	return newConn(nopConn{}, bufio.NewReaderSize(nopConn{}, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
		compression:    compression,
	})
}

func newReadConn(frameStream []byte) *Conn {
	lr := &loopReader{data: frameStream}
	return newConn(nopConn{}, bufio.NewReaderSize(lr, benchReadBufSize), true, connOpts{
		maxMessageSize: defaultMaxMessageSize,
	})
}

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

func benchLoopbackCompress(b *testing.B) (*Conn, *Conn, func()) {
	b.Helper()
	server, client, cleanup := benchLoopback(b)
	server.enableCompression()
	client.enableCompression()
	return server, client, cleanup
}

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
