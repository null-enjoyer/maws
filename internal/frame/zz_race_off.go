//go:build !race

package frame

// checkNoOverlap is a no-op in non-race builds so the MaskCopy hot path pays nothing
func checkNoOverlap(dst, src []byte) {}
