package handler

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

const ns = "hub-workloads"

// backend is an in-cluster service stand-in. It records what it received.
type backend struct {
	srv       *httptest.Server
	mu        sync.Mutex
	got       []*http.Request
	lastWrite chan time.Time
}

func newBackend(t *testing.T) *backend {
	t.Helper()
	b := &backend{lastWrite: make(chan time.Time, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("/sse", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		rc := http.NewResponseController(w)
		for i := range 5 {
			if i > 0 {
				time.Sleep(100 * time.Millisecond)
			}
			if i == 4 {
				b.lastWrite <- time.Now()
			}
			_, _ = fmt.Fprintf(w, "data: chunk %d\n\n", i)
			_ = rc.Flush()
		}
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for {
			typ, msg, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if err := c.Write(r.Context(), typ, append([]byte("echo: "), msg...)); err != nil {
				return
			}
		}
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		b.got = append(b.got, r.Clone(context.Background()))
		b.mu.Unlock()
		w.Header().Set("X-Backend", "yes")
		_, _ = fmt.Fprintf(w, "%s %s", r.Method, r.URL.RequestURI())
	})
	b.srv = httptest.NewServer(mux)
	t.Cleanup(b.srv.Close)
	return b
}

func (b *backend) last(t *testing.T) *http.Request {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	require.NotEmpty(t, b.got, "the backend got nothing")
	return b.got[len(b.got)-1]
}

// targets records the service lookups and sends them all to the backend.
type targets struct {
	mu    sync.Mutex
	calls []string
	addr  string
}

func (tg *targets) fn(namespace, service string, port int) string {
	tg.mu.Lock()
	defer tg.mu.Unlock()
	tg.calls = append(tg.calls, fmt.Sprintf("%s/%s:%d", namespace, service, port))
	return tg.addr
}

func newAgentHandler(t *testing.T, b *backend) (http.Handler, *targets) {
	t.Helper()
	tg := &targets{addr: b.srv.Listener.Addr().String()}
	return mustNew(t, Options{Namespace: ns, ServiceTarget: tg.fn}), tg
}

// mustNew builds the handler; without opts.Kube, /k8s/ points at an
// apiserver address where nothing listens.
func mustNew(t *testing.T, opts Options) http.Handler {
	t.Helper()
	if opts.Kube == nil {
		opts.Kube = &rest.Config{Host: "https://127.0.0.1:1", BearerToken: "unused"}
	}
	h, err := New(opts)
	require.NoError(t, err)
	return h
}

func TestHealthz(t *testing.T) {
	rec := httptest.NewRecorder()
	mustNew(t, Options{Namespace: ns}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "ok\n", rec.Body.String())

	rec = httptest.NewRecorder()
	mustNew(t, Options{Namespace: ns}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/other", nil))
	require.Equal(t, http.StatusNotFound, rec.Code)
}

func TestClusterDNSTarget(t *testing.T) {
	require.Equal(t, "inf-qwen.hub-workloads.svc:8000", clusterDNSTarget(ns, "inf-qwen", 8000))
}

func TestSvcRefusals(t *testing.T) {
	h, tg := newAgentHandler(t, newBackend(t))
	tests := []struct {
		path   string
		status int
		code   string
	}{
		{"/svc/kube-system/kube-dns/53/", http.StatusForbidden, "forbidden"},
		{"/svc/hub-workloads%2Fx/inf-a/8000/", http.StatusForbidden, "forbidden"},
		{"/svc/default/inf-a/8000/v1/models", http.StatusForbidden, "forbidden"},
		{"/svc/hub-workloads/Inf_A/8000/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a.other/8000/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf%2Fa/8000/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a/0/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a/65536/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a/http/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a/+80/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a/080/", http.StatusBadRequest, codeBadRequest},
		{"/svc/hub-workloads/inf-a", http.StatusNotFound, "not_found"},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.URL = &url.URL{Path: mustUnescape(tt.path), RawPath: tt.path}
			req.RequestURI = tt.path
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			require.Equal(t, tt.status, rec.Code)
			var e api.APIError
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&e))
			require.Equal(t, tt.code, e.Code)
		})
	}
	require.Empty(t, tg.calls, "nothing was dialled")
}

func mustUnescape(p string) string {
	u, err := url.PathUnescape(p)
	if err != nil {
		return p
	}
	return u
}

// Path (escapes included), query, method and body reach the service; the
// hub's identity headers don't.
func TestSvcProxyKeepsPathAndQuery(t *testing.T) {
	b := newBackend(t)
	h, tg := newAgentHandler(t, b)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/svc/hub-workloads/inf-qwen/8000/v1/a%2Fb/chat?stream=true&x=%2F", strings.NewReader(`{"model":"m"}`))
	require.NoError(t, err)
	req.Header.Set("X-Hub-Identity-User", "local:admin")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "yes", resp.Header.Get("X-Backend"))
	require.Equal(t, "POST /v1/a%2Fb/chat?stream=true&x=%2F", string(body))

	got := b.last(t)
	require.Equal(t, "/v1/a/b/chat", got.URL.Path)
	require.Equal(t, "stream=true&x=%2F", got.URL.RawQuery)
	require.Empty(t, got.Header.Get("X-Hub-Identity-User"))
	require.Equal(t, b.srv.Listener.Addr().String(), got.Host)
	require.Equal(t, []string{"hub-workloads/inf-qwen:8000"}, tg.calls)

	// No path after the port means "/".
	resp, err = http.Get(srv.URL + "/svc/hub-workloads/inf-qwen/8000")
	require.NoError(t, err)
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, "GET /", string(body))
}

func TestSvcProxyUnreachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close()) // nothing listens there now
	h := mustNew(t, Options{Namespace: ns, ServiceTarget: func(string, string, int) string { return addr }})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/svc/hub-workloads/inf-a/8000/v1/models", nil))
	require.Equal(t, http.StatusBadGateway, rec.Code)
	var e api.APIError
	require.NoError(t, json.NewDecoder(rec.Body).Decode(&e))
	require.Equal(t, codeBadGateway, e.Code)
	require.Contains(t, e.Error, "inf-a port 8000")
}

// readSSE reads the stream and reports whether the first chunk arrived
// before the backend wrote the last one.
func readSSE(t *testing.T, resp *http.Response, lastWrite <-chan time.Time) {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	br := bufio.NewReader(resp.Body)
	line, err := br.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "data: chunk 0\n", line)
	firstAt := time.Now()
	rest, err := io.ReadAll(br)
	require.NoError(t, err)
	require.Contains(t, string(rest), "data: chunk 4")
	last := <-lastWrite
	require.True(t, firstAt.Before(last), "first chunk at %v, last written at %v: buffered", firstAt, last)
}

func TestSvcProxyStreamsSSE(t *testing.T) {
	b := newBackend(t)
	h, _ := newAgentHandler(t, b)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/svc/hub-workloads/inf-a/8000/sse")
	require.NoError(t, err)
	readSSE(t, resp, b.lastWrite)
}

func echoOverWebSocket(t *testing.T, client *http.Client, url string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: client})
	require.NoError(t, err)
	defer func() { _ = c.CloseNow() }()
	require.NoError(t, c.Write(ctx, websocket.MessageText, []byte("hi")))
	_, got, err := c.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "echo: hi", string(got))
	_ = c.Close(websocket.StatusNormalClosure, "")
}

func TestSvcProxyUpgrade(t *testing.T) {
	b := newBackend(t)
	h, _ := newAgentHandler(t, b)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	echoOverWebSocket(t, http.DefaultClient, "ws"+strings.TrimPrefix(srv.URL, "http")+"/svc/hub-workloads/inf-a/"+strconv.Itoa(8000)+"/ws")
}
