//go:build race

package pool

// raceEnabled reports whether the binary was built with the race detector. The
// Go race build deliberately makes sync.Pool drop Put'd entries (so a
// use-after-Put is observable), which defeats the exact backing-array reuse
// TestRecycle asserts; that test skips when this is set and is covered without
// -race.
const raceEnabled = true
