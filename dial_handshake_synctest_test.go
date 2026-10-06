//go:build go1.25

package maws

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

type cancelBeforeDeadlineConn struct {
	net.Conn
	cancel        context.CancelFunc
	futureStarted chan struct{}
	applyFuture   chan struct{}
}

func (c *cancelBeforeDeadlineConn) SetDeadline(deadline time.Time) error {
	if deadline.After(time.Now()) {
		c.cancel()
		close(c.futureStarted)
		<-c.applyFuture
	}
	return c.Conn.SetDeadline(deadline)
}

func TestDialConnCancellationDuringDeadlineInitialization(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()

		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Hour))
		defer cancel()
		futureStarted := make(chan struct{})
		applyFuture := make(chan struct{})
		wrapped := &cancelBeforeDeadlineConn{
			Conn:          client,
			cancel:        cancel,
			futureStarted: futureStarted,
			applyFuture:   applyFuture,
		}
		stallResponse := make(chan struct{})
		defer close(stallResponse)
		go func() {
			_, _ = http.ReadRequest(bufio.NewReader(server))
			<-stallResponse
		}()

		result := make(chan error, 1)
		go func() {
			_, _, err := (&Dialer{}).DialConn(ctx, wrapped, "ws://example.com/")
			result <- err
		}()
		<-futureStarted
		synctest.Wait()
		close(applyFuture)
		synctest.Wait()

		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("DialConn error = %v, want context.Canceled", err)
			}
		default:
			t.Fatal("DialConn remained blocked after cancellation")
		}
	})
}
