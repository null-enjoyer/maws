package pool

// Read-only accessors for the per-class retained-byte counters of the mid/big
// free-lists. They exist so tests in OTHER packages (e.g. package ws's deflate
// idle probe) can assert the exact pooled-retention bound — midRetained/bigRetained
// are unexported, so the probe cannot read them directly. Each takes the matching
// mutex for a consistent snapshot; they are harmless in production (read-only, no
// mutation of pool state).

// MidRetainedBytes returns the total bytes currently cached across all mid-class
// buckets. It is guaranteed to be in [0, midBudget].
func MidRetainedBytes() int64 {
	midMu.Lock()
	defer midMu.Unlock()
	return midRetained
}

// BigRetainedBytes returns the total bytes currently cached across all big-class
// buckets. It is guaranteed to be in [0, bigBudget].
func BigRetainedBytes() int64 {
	bigMu.Lock()
	defer bigMu.Unlock()
	return bigRetained
}
