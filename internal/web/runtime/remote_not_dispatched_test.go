package runtime

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIsNotDispatched(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj, _ := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		_ = conn.Close()
	}))
	addr := srv.Listener.Addr().String()
	_, resetErr := http.Post("http://"+addr, "text/plain", nil)
	srv.Close()
	_, refusedErr := http.Post("http://"+addr, "text/plain", nil)

	if !IsNotDispatched(refusedErr) {
		t.Fatalf("refused connection must be provably undispatched: %v", refusedErr)
	}
	if IsNotDispatched(resetErr) {
		t.Fatalf("a reset after connect is ambiguous: %v", resetErr)
	}
	if IsNotDispatched(errors.New("HTTP 503")) || IsNotDispatched(&net.OpError{Op: "read"}) {
		t.Fatal("non-dial errors are ambiguous")
	}
}
