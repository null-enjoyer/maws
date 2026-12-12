package graceful

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

// Serve stops HTTP admission before draining any tracked WebSockets.
// The caller closes the Engine, if any, after Serve returns.
func Serve(ctx context.Context, ln net.Listener, handler http.Handler, conns *Conns) error {
	srv := &http.Server{Handler: handler}
	ctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if conns != nil {
			conns.StopAdmission()
		}
		if err := srv.Shutdown(shutdown); err != nil {
			_ = srv.Close()
		}
		if conns != nil {
			conns.Shutdown(shutdown)
		}
	}()
	err := srv.Serve(ln)
	stop()
	<-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
