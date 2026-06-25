package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	ws "github.com/null-enjoyer/maws"
)

func echo(w http.ResponseWriter, r *http.Request) {
	u := &ws.Upgrader{
		OriginPatterns: []string{"*"},

		Compression: true,
	}

	c, err := u.Upgrade(w, r)
	if err != nil {
		return
	}
	defer c.CloseNow()

	for {
		typ, rdr, err := c.NextReader()
		if err != nil {
			return
		}
		wtr, err := c.NextWriter(typ)
		if err != nil {
			return
		}
		if _, err := io.Copy(wtr, rdr); err != nil {
			return
		}
		if err := wtr.Close(); err != nil {
			return
		}
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addr := ":9005"
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(echo)}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("maws compression echo server listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}
	log.Println("server stopped")
}
