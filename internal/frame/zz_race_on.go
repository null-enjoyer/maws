//go:build race

package frame

import "unsafe"

// checkNoOverlap panics if dst and src share any bytes. MaskCopy requires
// disjoint buffers - an aliased call would silently corrupt its output, so the
// race build turns that latent precondition into a loud failure
func checkNoOverlap(dst, src []byte) {
	if len(dst) == 0 || len(src) == 0 {
		return
	}
	d0 := uintptr(unsafe.Pointer(&dst[0]))
	d1 := d0 + uintptr(len(dst))
	s0 := uintptr(unsafe.Pointer(&src[0]))
	s1 := s0 + uintptr(len(src))
	if d0 < s1 && s0 < d1 {
		panic("frame: MaskCopy dst overlaps src")
	}
}
