package maws

import (
	"bufio"
	"bytes"
	"compress/flate"
	"errors"
	"io"
	"net"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/null-enjoyer/maws/internal/frame"
	"github.com/null-enjoyer/maws/internal/pmd"
	"github.com/null-enjoyer/maws/internal/pool"
)

func TestConnDeflateStreamBytesPerOp(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation measurement is unreliable under -race")
	}
	old := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(old)
	for _, corpus := range deflateCorpora {
		for _, size := range []int{64 << 10, 64<<10 + 1, 96 << 10, 1 << 20} {
			t.Run(corpus.name+"/"+itoa(size), func(t *testing.T) {
				c := newDeflateReadEchoConn(compressedClientFrame(corpus.gen(size)))
				step := func() {
					_, r, err := c.NextReader()
					if err != nil {
						t.Fatal(err)
					}
					w, err := c.NextWriter(Binary)
					if err != nil {
						t.Fatal(err)
					}
					if n, err := io.Copy(w, r); err != nil || n != int64(size) {
						t.Fatalf("copy: n=%d, err=%v", n, err)
					}
					if err := w.Close(); err != nil {
						t.Fatal(err)
					}
				}
				for range 4 {
					step()
				}
				const messages = 32
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				for range messages {
					step()
				}
				runtime.ReadMemStats(&after)
				bytesPerOp := (after.TotalAlloc - before.TotalAlloc) / messages
				t.Logf("%d bytes/op", bytesPerOp)
				if bytesPerOp > 64<<10 {
					t.Fatalf("stream echo allocated %d bytes/op, want <=64 KiB", bytesPerOp)
				}
			})
		}
	}
}

type streamErrorConn struct {
	nopConn
	err    error
	accept int
}

func (c *streamErrorConn) Write(p []byte) (int, error) {
	if c.err != nil {
		n := min(c.accept, len(p))
		c.accept -= n
		if n == len(p) {
			return n, nil
		}
		return n, c.err
	}
	return len(p), nil
}

func TestCompressedWriterFailedVectoredWriteClearsAliases(t *testing.T) {
	errTransport := errors.New("partial transport failure")
	for _, corpus := range deflateCorpora {
		for _, accept := range []int{0, 1, frame.MaxHeaderSize + 7} {
			t.Run(corpus.name+"/accept="+itoa(accept), func(t *testing.T) {
				transport := &streamErrorConn{err: errTransport, accept: accept}
				c := newConn(transport, bufio.NewReader(nopConn{}), true, connOpts{compression: true})
				w, err := c.NextWriter(Binary)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(corpus.gen(1 << 20)); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); !errors.Is(err, errTransport) {
					t.Fatalf("Close: got %v, want transport failure", err)
				}
				if c.wvec[0] != nil || c.wvec[1] != nil || c.wbufs != nil {
					t.Fatal("failed vectored write retained buffer aliases")
				}
				if c.writerCompRef != nil || c.writeCompRef != nil || c.writerCompBuf != nil || c.writeCompBuf != nil {
					t.Fatal("failed writer retained pooled plaintext or compressed storage")
				}
				if err := c.WriteMessage(Binary, []byte("later")); !errors.Is(err, errTransport) {
					t.Fatalf("sticky error: got %v, want transport failure", err)
				}
			})
		}
	}
}

func TestCompressedWriterReleasesStorage(t *testing.T) {
	errTransport := errors.New("transport failure")
	for _, action := range []string{"finish", "next_writer", "write_message", "close", "close_now", "write_error", "control_error", "compression_error"} {
		t.Run(action, func(t *testing.T) {
			transport := &streamErrorConn{}
			c := newConn(transport, bufio.NewReader(nopConn{}), true, connOpts{compression: true})
			w, err := c.NextWriter(Binary)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(makeCompressible(1 << 20)); err != nil {
				t.Fatal(err)
			}
			var wantErr error
			switch action {
			case "finish":
				err = w.Close()
			case "next_writer":
				_, err = c.NextWriter(Binary)
			case "write_message":
				err = c.WriteMessage(Binary, []byte("next"))
			case "close":
				err = c.Close(StatusNormalClosure, "")
			case "close_now":
				err = c.CloseNow()
				if _, nextErr := c.NextWriter(Binary); !errors.Is(nextErr, net.ErrClosed) {
					t.Fatalf("NextWriter after CloseNow: %v", nextErr)
				}
			case "write_error":
				transport.err = errTransport
				wantErr = errTransport
				err = w.Close()
			case "control_error":
				transport.err = errTransport
				wantErr = errTransport
				err = c.Ping(nil)
			case "compression_error":
				c.compressionLevel = 100
				err = w.Close()
				if err == nil {
					t.Fatal("invalid compression level succeeded")
				}
				wantErr = err
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("got %v, want %v", err, wantErr)
			}
			if _, err := w.Write([]byte("stale")); !errors.Is(err, errWriteClosed) {
				t.Fatalf("stale Write: %v", err)
			}
			if err := w.Close(); !errors.Is(err, errWriteClosed) {
				t.Fatalf("stale Close: %v", err)
			}
			if c.writerCompRef != nil || cap(c.writerCompBuf) > peakBufThreshold {
				t.Fatalf("finished writer retains %d bytes, pooled=%v", cap(c.writerCompBuf), c.writerCompRef != nil)
			}
		})
	}
}

func TestCompressedWriterDropsOversizedStorage(t *testing.T) {
	c := newDeflateEchoConn()
	w, err := c.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	chunk := makeCompressible(32 << 10)
	for size := 0; size <= pool.MaxMid; size += len(chunk) {
		if _, err := w.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if c.writerCompRef != nil || c.writerCompBuf != nil || c.writerCompHint != 0 {
		t.Fatalf("oversized body retained: capacity=%d, hint=%d", cap(c.writerCompBuf), c.writerCompHint)
	}
}

func TestCompressedWriterHintDoesNotEnlargeTinyBody(t *testing.T) {
	c := newDeflateEchoConn()
	w, err := c.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(makeCompressible(pool.MaxMid)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = c.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if cap(c.writerCompBuf) > peakBufThreshold {
		t.Fatalf("one-byte body borrowed large storage: capacity=%d", cap(c.writerCompBuf))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestClosedCompressedWriterReleasesStorageAfterBusyCloseNow(t *testing.T) {
	for _, action := range []string{"write", "close", "next_writer"} {
		t.Run(action, func(t *testing.T) {
			c := newDeflateEchoConn()
			w, err := c.NextWriter(Binary)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(makeCompressible(1 << 20)); err != nil {
				t.Fatal(err)
			}
			c.lock()
			err = c.CloseNow()
			c.unlock()
			if err != nil {
				t.Fatal(err)
			}
			switch action {
			case "write":
				var n int
				n, err = w.Write([]byte("closed"))
				if n != 0 {
					t.Fatalf("closed writer accepted %d bytes", n)
				}
			case "close":
				err = w.Close()
			case "next_writer":
				_, err = c.NextWriter(Binary)
			}
			if !errors.Is(err, net.ErrClosed) {
				t.Fatalf("got %v, want net.ErrClosed", err)
			}
			if c.writerOpen || c.writerCompRef != nil || c.writerCompBuf != nil {
				t.Fatal("closed writer retained its pooled body")
			}
		})
	}
}

type blockingStreamFactory struct {
	started chan struct{}
	release chan struct{}
}

func (f *blockingStreamFactory) NewFlateWriter(level int) (FlateWriter, error) {
	w, err := flate.NewWriter(io.Discard, level)
	return &blockingStreamCompressor{FlateWriter: w, factory: f}, err
}

type blockingStreamCompressor struct {
	FlateWriter
	factory *blockingStreamFactory
}

func (w *blockingStreamCompressor) Write(p []byte) (int, error) {
	close(w.factory.started)
	<-w.factory.release
	return w.FlateWriter.Write(p)
}

func TestCloseNowDoesNotWaitForCompressedWriter(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	factory := &blockingStreamFactory{started: make(chan struct{}), release: make(chan struct{})}
	defer close(factory.release)
	c := newConn(server, bufio.NewReader(server), true, connOpts{compression: true, flateFactory: factory})
	w, err := c.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(makeCompressible(1 << 20)); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- w.Close() }()
	<-factory.started
	closed := make(chan error, 1)
	go func() { closed <- c.CloseNow() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("CloseNow waited for the compressor")
	}
	factory.release <- struct{}{}
	if err := <-finished; err == nil {
		t.Fatal("writer succeeded after transport close")
	}
	if c.writerCompRef != nil || cap(c.writerCompBuf) > peakBufThreshold {
		t.Fatal("failed writer retained plaintext storage")
	}
}

type streamWireConn struct {
	nopConn
	wire bytes.Buffer
}

func (c *streamWireConn) Write(p []byte) (int, error) {
	return c.wire.Write(p)
}

func TestCompressedWriterChunkedWire(t *testing.T) {
	for _, isServer := range []bool{true, false} {
		side := "client"
		if isServer {
			side = "server"
		}
		for _, corpus := range deflateCorpora {
			t.Run(corpus.name+"/"+side, func(t *testing.T) {
				transport := &streamWireConn{}
				c := newConn(transport, bufio.NewReader(nopConn{}), isServer, connOpts{compression: true})
				body := corpus.gen(1 << 20)
				w, err := c.NextWriter(Binary)
				if err != nil {
					t.Fatal(err)
				}
				for start := 0; start < len(body); start += 32 << 10 {
					if n, err := w.Write(body[start : start+32<<10]); err != nil || n != 32<<10 {
						t.Fatalf("chunk: n=%d, err=%v", n, err)
					}
					if start == 0 {
						if err := c.Ping([]byte("ping")); err != nil {
							t.Fatal(err)
						}
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				wire := bufio.NewReader(bytes.NewReader(transport.wire.Bytes()))
				h, data := readFrame(t, wire)
				if h.Opcode != frame.OpPing || h.Masked == isServer || string(data) != "ping" {
					t.Fatalf("ping: header=%+v, data=%q", h, data)
				}
				h, data = readFrame(t, wire)
				if h.Opcode != frame.OpBinary || !h.FIN || h.Masked == isServer || h.RSV1 != (corpus.name != "random") {
					t.Fatalf("data header: %+v", h)
				}
				if h.RSV1 {
					data, err = pmd.Decompress(nil, data, len(body))
					if err != nil {
						t.Fatal(err)
					}
				}
				if !bytes.Equal(data, body) {
					t.Fatal("chunked body changed on the wire")
				}
				if _, err := wire.ReadByte(); err != io.EOF {
					t.Fatalf("unexpected trailing data: %v", err)
				}
			})
		}
	}
}

func BenchmarkConnDeflateStreamEcho(b *testing.B) {
	for _, size := range []int{64 << 10, 1 << 20} {
		for _, corpus := range deflateCorpora {
			b.Run(corpus.name+"/"+itoa(size), func(b *testing.B) {
				c := newDeflateReadEchoConn(compressedClientFrame(corpus.gen(size)))
				b.SetBytes(int64(size))
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					_, r, err := c.NextReader()
					if err != nil {
						b.Fatal(err)
					}
					w, err := c.NextWriter(Binary)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := io.Copy(w, r); err != nil {
						b.Fatal(err)
					}
					if err := w.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestCompressorFailureDoesNotPublishPartialMessages(t *testing.T) {
	for _, stream := range []bool{false, true} {
		f := new(countFactory)
		c, wire := newCaptureServer(true, f)
		f.failWrite.Store(true)
		payload := bytes.Repeat([]byte("x"), pool.MinMid)
		if stream {
			w, err := c.NextWriter(Binary)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = w.Write(payload); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.WriteMessage(Binary, payload); !errors.Is(err, errInjected) {
			t.Fatalf("stream=%v: got %v, want compressor error", stream, err)
		}
		if len(wire.bytes()) != 0 || c.writeCompRef != nil || c.writerCompRef != nil {
			t.Fatalf("stream=%v: partial write or retained buffer", stream)
		}
		f.failWrite.Store(false)
		if err := c.WriteMessage(Text, []byte("ok")); err != nil {
			t.Fatal(err)
		}
		h, got, err := readFrameSafe(bufio.NewReader(bytes.NewReader(wire.bytes())))
		if err != nil || !h.FIN || h.Opcode != frame.OpText || string(got) != "ok" {
			t.Fatalf("stream=%v: unexpected recovery frame %v %q %v", stream, h, got, err)
		}
	}
}

func TestStreamingFlushFailureIsSticky(t *testing.T) {
	tr := &handshakeCaptureConn{err: io.ErrClosedPipe}
	c := newConn(tr, bufio.NewReader(tr), true, connOpts{writeBufferSize: 32})
	w, err := c.NextWriter(Binary)
	if err != nil {
		t.Fatal(err)
	}
	n, err := w.Write(make([]byte, 100))
	if n != 32 || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write: %d, %v", n, err)
	}
	tr.err = nil
	if err := c.WriteMessage(Binary, nil); !errors.Is(err, io.ErrClosedPipe) || tr.wire.Len() != 0 {
		t.Fatalf("write after failure: %v", err)
	}
}

func TestInvalidMessageTypeDoesNotInterruptWriter(t *testing.T) {
	c, wire := newCaptureServer(false, nil)
	w, err := c.NextWriter(Text)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write([]byte("start")); err != nil {
		t.Fatal(err)
	}
	if _, err = c.NextWriter(0); err == nil {
		t.Error("accepted invalid streaming type")
	}
	if err = c.WriteMessage(0, nil); err == nil {
		t.Error("accepted invalid message type")
	}
	if _, err = NewPreparedMessage(0, nil); err == nil {
		t.Error("accepted invalid prepared type")
	}
	if _, err = w.Write([]byte(" end")); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	h, msg, err := readFrameSafe(bufio.NewReader(bytes.NewReader(wire.bytes())))
	if err != nil || !h.FIN || h.Opcode != frame.OpText || string(msg) != "start end" {
		t.Fatalf("frame: %v %q %v", h, msg, err)
	}
}
