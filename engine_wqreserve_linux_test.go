//go:build linux

package maws

import (
	"bytes"
	"strconv"
	"testing"
)

func TestEngineWriteQueueReservation(t *testing.T) {
	for _, tt := range []struct {
		name                                   string
		capacity, length, offset, extra, limit int
	}{
		{"available tail", 64, 32, 16, 16, 64},
		{"reclaim prefix", 64, 64, 24, 24, 64},
		{"grow with prefix", 32, 32, 8, 24, 64},
		{"growth capped at limit", 48, 48, 8, 24, 64},
		{"zero limit", 32, 32, 8, 48, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			queue := make([]byte, tt.length, tt.capacity)
			for i := range queue {
				queue[i] = byte(i)
			}
			expected := append([]byte(nil), queue[tt.offset:]...)
			ec := &engineConn{wq: queue, woff: tt.offset, shard: &shard{e: &Engine{wqLimit: tt.limit}}}
			old := &ec.wq[0]
			ec.reserveQueueLocked(tt.extra)
			if !bytes.Equal(ec.wq[ec.woff:], expected) {
				t.Fatal("pending bytes changed")
			}
			if cap(ec.wq)-len(ec.wq) < tt.extra {
				t.Fatal("insufficient reserved capacity")
			}
			if tt.limit > 0 && cap(ec.wq) > tt.limit {
				t.Fatalf("capacity %d exceeds limit %d", cap(ec.wq), tt.limit)
			}
			if tt.length+tt.extra <= tt.capacity && (&ec.wq[0] != old || ec.woff != tt.offset) {
				t.Fatal("moved queue despite available tail")
			}
			if tt.length-tt.offset+tt.extra <= tt.capacity && &ec.wq[0] != old {
				t.Fatal("allocated instead of reclaiming prefix")
			}
		})
	}
}

func TestEngineWriteQueueOwnsAppendedPayload(t *testing.T) {
	for _, size := range []int{0, 1, 125, 126, 65535, 65536} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			ec := &engineConn{wq: []byte{0x82, 0}, shard: &shard{e: &Engine{wqLimit: 1 << 20}}, epolloutArmed: true}
			payload := bytes.Repeat([]byte{0x5a}, size)
			header := []byte{0x82, 0}
			if size < 126 {
				header[1] = byte(size)
			} else if size <= 65535 {
				header = []byte{0x82, 126, byte(size >> 8), byte(size)}
			} else {
				header = []byte{0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0}
			}
			expected := append([]byte{0x82, 0}, header...)
			expected = append(expected, payload...)
			if _, err := ec.writeFrame(header, payload); err != nil {
				t.Fatal(err)
			}
			for i := range header {
				header[i] = 0
			}
			for i := range payload {
				payload[i] = 0
			}
			if !bytes.Equal(ec.wq[ec.woff:], expected) {
				t.Fatal("queued bytes alias input or changed order")
			}
		})
	}
}
