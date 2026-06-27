package pool

// MidRetainedBytes reports the total bytes currently held idle in the mid tier's free-list.
func MidRetainedBytes() int64 {
	midMu.Lock()
	defer midMu.Unlock()
	return midRetained
}

// BigRetainedBytes reports the total bytes currently held idle in the big tier's free-list.
func BigRetainedBytes() int64 {
	bigMu.Lock()
	defer bigMu.Unlock()
	return bigRetained
}
