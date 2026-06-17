//go:build !race

package pool

// raceEnabled reports whether the binary was built with the race detector.
const raceEnabled = false
