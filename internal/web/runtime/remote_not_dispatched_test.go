package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mhsanaei/3x-ui/v3/internal/database/model"
	"github.com/mhsanaei/3x-ui/v3/internal/util/netsafe"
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
	for name, err := range map[string]error{
		"dns":      &net.DNSError{Err: "no such host", Name: "node.invalid"},
		"blocked":  fmt.Errorf("%w 10.0.0.1", netsafe.ErrPrivateAddressBlocked),
		"not sent": &remoteNotSentError{errors.New("node has no API token configured")},
	} {
		if !IsNotDispatched(err) {
			t.Fatalf("%s failure never left this process", name)
		}
	}
	r := &Remote{node: &model.Node{}}
	if _, err := r.do(context.Background(), http.MethodPost, "x", nil); !IsNotDispatched(err) {
		t.Fatalf("pre-send failure must be provably undispatched: %v", err)
	}
	if IsNotDispatched(errors.New("HTTP 503")) || IsNotDispatched(&net.OpError{Op: "read"}) {
		t.Fatal("non-dial errors are ambiguous")
	}
}
