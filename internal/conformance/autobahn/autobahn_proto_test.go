package autobahn

import "testing"

func TestAutobahnProto(t *testing.T) {
	srv := newProtoEchoServer()
	defer srv.Close()
	runAutobahnCatalog(t, srv.addr, "Go-native, push parser")
}
