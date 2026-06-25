package pool

func MidRetainedBytes() int64 {
	midMu.Lock()
	defer midMu.Unlock()
	return midRetained
}

func BigRetainedBytes() int64 {
	bigMu.Lock()
	defer bigMu.Unlock()
	return bigRetained
}
