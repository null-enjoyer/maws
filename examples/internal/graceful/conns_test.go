package graceful

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestShutdownLetsActiveConnectionFinishAfterCloseFrame(t *testing.T) {
	conns := NewConns()
	closed := make(chan struct{})
	done, ok := conns.Track(func(time.Time) { close(closed) }, func() { t.Error("active connection was force-closed") })
	if !ok {
		t.Fatal("Track rejected an active server")
	}
	go func() {
		<-closed
		done()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conns.Shutdown(ctx)
}

func TestShutdownForceClosesStalledConnectionAndWaitsForCleanup(t *testing.T) {
	conns := NewConns()
	var closeFrames atomic.Int32
	started := make(chan struct{}, 2)
	cleaned := make(chan struct{}, 2)
	for range 2 {
		forceClosed := make(chan struct{})
		done, ok := conns.Track(func(time.Time) {
			closeFrames.Add(1)
			started <- struct{}{}
			<-forceClosed
		}, func() { close(forceClosed) })
		if !ok {
			t.Fatal("Track rejected an active server")
		}
		go func() {
			<-forceClosed
			time.Sleep(10 * time.Millisecond)
			cleaned <- struct{}{}
			done()
		}()
	}

	ctx, cancel := context.WithCancel(context.Background())
	shutdownDone := make(chan struct{})
	go func() {
		conns.Shutdown(ctx)
		close(shutdownDone)
	}()
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("close frame attempt did not start")
		}
	}
	cancel()
	select {
	case <-shutdownDone:
	case <-time.After(time.Second):
		t.Fatal("Shutdown did not force stalled connections closed")
	}
	if closeFrames.Load() != 2 {
		t.Fatalf("close frames = %d, want 2", closeFrames.Load())
	}
	for range 2 {
		select {
		case <-cleaned:
		default:
			t.Fatal("Shutdown returned before stalled connection cleanup")
		}
	}
	if _, ok := conns.Track(func(time.Time) {}, func() {}); ok {
		t.Fatal("Track accepted a connection after shutdown began")
	}
}

func TestShutdownWithoutConnections(t *testing.T) {
	conns := NewConns()
	conns.Shutdown(t.Context())
	conns.StopAdmission()
	if _, ok := conns.Track(nil, nil); ok {
		t.Fatal("admitted a connection after shutdown")
	}
}

func TestServeStopsOnListenerFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	conns := NewConns()
	if err := Serve(t.Context(), ln, http.NotFoundHandler(), conns); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("serve: %v", err)
	}
	if _, ok := conns.Track(nil, nil); ok {
		t.Fatal("admitted connection after listener failure")
	}
}
