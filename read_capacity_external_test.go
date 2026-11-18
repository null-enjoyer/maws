package maws_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/null-enjoyer/maws"
)

func TestReadMessageCapacityPublicAPI(t *testing.T) {
	for _, side := range []string{"server", "client"} {
		t.Run(side, func(t *testing.T) {
			accepted := make(chan *maws.Conn, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var up maws.Upgrader
				c, err := up.Upgrade(w, r)
				if err == nil {
					accepted <- c
				}
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client, _, err := maws.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"))
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseNow()
			server := <-accepted
			defer server.CloseNow()
			reader, writer := server, client
			if side == "client" {
				reader, writer = client, server
			}
			deadline := time.Now().Add(5 * time.Second)
			if err := reader.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if err := writer.SetWriteDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			sizes := []int{1024, 4 << 20, 64, 64, 0, 256 << 10, 64, 4 << 20}
			written := make(chan error, 1)
			go func() {
				for i, size := range sizes {
					if err := writer.WriteMessage(maws.Binary, bytes.Repeat([]byte{byte(i)}, size)); err != nil {
						written <- err
						return
					}
				}
				written <- nil
			}()
			buf := make([]byte, sizes[0])
			var retained []byte
			for i, size := range sizes {
				var mt maws.MessageType
				var got []byte
				if i == 0 {
					mt, got, err = reader.ReadMessageInto(buf)
				} else {
					mt, got, err = reader.ReadMessage()
				}
				if err != nil || mt != maws.Binary || !bytes.Equal(got, bytes.Repeat([]byte{byte(i)}, size)) {
					t.Fatalf("message %d: got (%v, %d bytes, %v)", i, mt, len(got), err)
				}
				if cap(got) != size {
					t.Fatalf("message %d: capacity %d, want %d", i, cap(got), size)
				}
				if i == 0 && &got[0] != &buf[0] {
					t.Fatal("exact-capacity read replaced caller storage")
				}
				if i == 1 {
					retained = got
				}
			}
			if err := <-written; err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(retained, bytes.Repeat([]byte{1}, sizes[1])) {
				t.Fatal("later reads overwrote an earlier result")
			}
		})
	}
}
