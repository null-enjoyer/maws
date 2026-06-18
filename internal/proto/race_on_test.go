//go:build race

package proto

// raceEnabled reports whether the binary was built with the race detector.
// AllocsPerRun is unreliable under -race (the detector adds shadow
// allocations), so the allocation-budget tests skip when it is set and are run
// without -race for the alloc gate.
const raceEnabled = true
