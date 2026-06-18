//go:build race

package ws

// raceEnabled is true when the test binary is built with -race. The deflate
// allocation-MEASUREMENT tests (count/bytes per op) skip under -race: the race
// detector instruments memory and disrupts the codec sync.Pool reuse, so
// testing.AllocsPerRun / TotalAlloc deltas no longer reflect the real
// (non-instrumented) allocation profile. The concurrency safety of the pool hooks
// is covered by the -race run of the functional tests (parser/pool/full suite).
const raceEnabled = true
