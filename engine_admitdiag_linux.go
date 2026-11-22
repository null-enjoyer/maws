//go:build linux && maws_admitdiag

package maws

// AdmissionDiag reports Engine.Serve admission sources: connections from
// ln.Accept with a loop handshake, connections from accept4, and direct drains
// that found the accept queue empty. Built only with the maws_admitdiag tag.
// It is an unstable diagnostic, not part of the API.
func (e *Engine) AdmissionDiag() (listenerAccepts, directAccepts, emptyDrains uint64) {
	for _, s := range e.shards {
		listenerAccepts += s.admit.listenerAccepts.Load()
		directAccepts += s.admit.directAccepts.Load()
		emptyDrains += s.admit.emptyDrains.Load()
	}
	return listenerAccepts, directAccepts, emptyDrains
}
