package handler

import (
	"context"
	"crypto/x509"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/ids"
	"github.com/jxdn/gpucloud-api/tunnel"
	"github.com/stretchr/testify/require"
)

// throughTunnel connects this handler to a TLS fake hub over the real tunnel
// and returns an HTTP client whose requests go hub → tunnel → handler, the
// way the hub's proxies will send them (spec 09 §7.3, §7.4).
func throughTunnel(t *testing.T, h http.Handler) *http.Client {
	t.Helper()
	token := ids.NewToken()
	sessions := make(chan *tunnel.Session, 1)
	hub := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != tunnel.Path || r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		s, err := tunnel.Serve(w, r, tunnel.ServeOptions{})
		if err != nil {
			return
		}
		sessions <- s
		<-s.Done()
	}))
	hub.Config.ErrorLog = log.New(io.Discard, "", 0)
	hub.StartTLS()
	t.Cleanup(hub.Close)
	pool := x509.NewCertPool()
	pool.AddCert(hub.Certificate())

	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer "+token)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = tunnel.Dial(ctx, hub.URL, hdr, h, tunnel.DialOptions{RootCAs: pool})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case s := <-sessions:
		return &http.Client{Transport: s.Transport(), Timeout: 10 * time.Second}
	case <-time.After(5 * time.Second):
		t.Fatal("agent did not connect")
		return nil
	}
}

// T07 accept 2-5 against the real agent handler: /healthz, /svc with path
// and query kept (the DNS target overridden to an httptest backend), SSE
// without buffering, and a WebSocket upgrade.
func TestHandlerThroughTunnel(t *testing.T) {
	b := newBackend(t)
	h, tg := newAgentHandler(t, b)
	client := throughTunnel(t, h)

	resp, err := client.Get("http://agent/healthz")
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "ok\n", string(body))

	resp, err = client.Get("http://agent/svc/hub-workloads/inf-qwen/8000/v1/models?limit=5&q=a%20b")
	require.NoError(t, err)
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "GET /v1/models?limit=5&q=a%20b", string(body))
	got := b.last(t)
	require.Equal(t, "/v1/models", got.URL.Path)
	require.Equal(t, "limit=5&q=a%20b", got.URL.RawQuery)
	require.Contains(t, tg.calls, "hub-workloads/inf-qwen:8000")

	resp, err = client.Get("http://agent/svc/kube-system/kube-dns/53/")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	resp, err = client.Get("http://agent/svc/hub-workloads/inf-qwen/8000/sse")
	require.NoError(t, err)
	readSSE(t, resp, b.lastWrite)

	echoOverWebSocket(t, &http.Client{Transport: client.Transport}, "ws://agent/svc/hub-workloads/inf-qwen/8000/ws")
}
