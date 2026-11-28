package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	"github.com/stretchr/testify/require"

	"github.com/jxdn/gpucloud-agent/internal/config"
)

// hubReply is one scripted answer of the fake hub.
type hubReply struct {
	status int
	state  *api.DesiredState // body for 200
	body   string            // raw body otherwise
	hold   bool              // block until the request is cancelled (the hub's long-poll hold)
}

// fakeHub stands in for GET /agent/v1/desired: it checks the agent auth
// headers like the hub does and answers with the scripted replies in order;
// past the end it holds every request, like a hub with nothing new.
type fakeHub struct {
	t         *testing.T
	clusterID string
	token     string

	mu      sync.Mutex
	replies []hubReply
	reqs    []*http.Request
	times   []time.Time
	got     chan struct{}
}

func newFakeHub(t *testing.T, replies ...hubReply) *fakeHub {
	return &fakeHub{t: t, clusterID: ids.NewClusterID(), token: ids.NewToken(), replies: replies, got: make(chan struct{}, 100)}
}

func (h *fakeHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != DesiredPath {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+h.token || r.Header.Get("X-Hub-Cluster-ID") != h.clusterID {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	h.mu.Lock()
	h.reqs = append(h.reqs, r.Clone(context.Background()))
	h.times = append(h.times, time.Now())
	reply := hubReply{hold: true}
	if len(h.replies) > 0 {
		reply, h.replies = h.replies[0], h.replies[1:]
	}
	h.mu.Unlock()
	h.got <- struct{}{}

	switch {
	case reply.hold:
		<-r.Context().Done()
	case reply.state != nil:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		_ = json.NewEncoder(w).Encode(reply.state)
	default:
		w.WriteHeader(reply.status)
		_, _ = io.WriteString(w, reply.body)
	}
}

// revisions returns the revision query parameter of every request so far.
func (h *fakeHub) revisions() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.reqs))
	for i, r := range h.reqs {
		out[i] = r.URL.Query().Get("revision")
	}
	return out
}

func (h *fakeHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.reqs)
}

// wait blocks until the hub has seen n requests.
func (h *fakeHub) wait(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for h.count() < n {
		select {
		case <-h.got:
		case <-deadline:
			t.Fatalf("hub got %d requests, want %d", h.count(), n)
		}
	}
}

// startTLS serves the fake hub over HTTPS and returns its URL and CA (PEM).
func (h *fakeHub) startTLS(t *testing.T) (string, []byte) {
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0) // failed handshakes are expected in some tests
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.URL, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
}

// transport trusts caPEM the way the agent does (system pool + HUB_CA_PEM).
func transport(t *testing.T, caPEM []byte) http.RoundTripper {
	t.Helper()
	pool, err := config.RootCAs(caPEM)
	require.NoError(t, err)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig.RootCAs = pool
	return tr
}

// fakeApplier records every state and fails as told.
type fakeApplier struct {
	mu     sync.Mutex
	states []api.DesiredState
	fail   func(st api.DesiredState, attempt int) error
}

func (f *fakeApplier) Apply(_ context.Context, st api.DesiredState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states = append(f.states, st)
	if f.fail != nil {
		return f.fail(st, len(f.states))
	}
	return nil
}

func (f *fakeApplier) revisions() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.states))
	for i, s := range f.states {
		out[i] = s.Revision
	}
	return out
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// newTestPoller builds a poller for hub with fast timings.
func newTestPoller(t *testing.T, h *fakeHub, url string, tr http.RoundTripper, a StateApplier, onApplied func(), logs io.Writer) *Poller {
	t.Helper()
	if logs == nil {
		logs = io.Discard
	}
	p, err := NewPoller(PollerOptions{
		HubURL: url, ClusterID: h.clusterID, Token: h.token, AgentVersion: "v0.1.0-test", APIVersion: "v0.6.0",
		Transport: tr, Applier: a, OnApplied: onApplied,
		Log: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	require.NoError(t, err)
	p.minPollInterval = time.Millisecond
	p.applyRetry = 20 * time.Millisecond
	p.minBackoff = 20 * time.Millisecond
	p.maxBackoff = 40 * time.Millisecond
	p.rejectedRetry = 50 * time.Millisecond
	return p
}

// runPoller runs p until the test ends and checks that it stops promptly.
// done is closed when Run returns.
func runPoller(t *testing.T, p *Poller) (cancel context.CancelFunc, done <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		p.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Error("poller did not stop")
		}
	})
	return cancel, ch
}

func state(t *testing.T, rev int64) *api.DesiredState {
	st := desiredState(t, rev, deployment("inf-a", "ep-aaaaaaaaaa"), service("inf-a", "ep-aaaaaaaaaa"))
	return &st
}

// The T14 poller test: 200 → 204 → 200 over TLS. lastApplied advances only
// after a fully successful apply; a failed apply is retried with the old
// revision; cancelling the context stops a poll the hub is holding.
func TestPollerSequence(t *testing.T) {
	hub := newFakeHub(t,
		hubReply{status: http.StatusOK, state: state(t, 1)},
		hubReply{status: http.StatusNoContent},
		hubReply{status: http.StatusOK, state: state(t, 2)}, // the apply fails
		hubReply{status: http.StatusOK, state: state(t, 2)}, // the retry succeeds
	)
	url, ca := hub.startTLS(t)
	applier := &fakeApplier{fail: func(st api.DesiredState, attempt int) error {
		if attempt == 2 {
			return errors.New("apply Deployment/inf-a: quota exceeded\napply Service/inf-a: boom")
		}
		return nil
	}}
	var applied atomic.Int32
	var mu sync.Mutex
	var seen []State
	var p *Poller
	p = newTestPoller(t, hub, url, transport(t, ca), applier, func() {
		applied.Add(1)
		mu.Lock()
		seen = append(seen, p.State())
		mu.Unlock()
	}, nil)
	require.Equal(t, State{}, p.State())
	cancel, done := runPoller(t, p)

	hub.wait(t, 5) // the fifth poll is held by the hub
	require.Equal(t, []string{"0", "1", "1", "1", "2"}, hub.revisions(), "the revision only moves after a full apply")
	require.Equal(t, []int64{1, 2, 2}, applier.revisions())
	require.Equal(t, int32(3), applied.Load(), "OnApplied after every apply attempt")

	mu.Lock()
	require.Equal(t, []State{
		{AppliedRevision: 1, EndpointIDs: []string{"ep-aaaaaaaaaa"}},
		{AppliedRevision: 1, EndpointIDs: []string{"ep-aaaaaaaaaa"}, ApplyError: "apply Deployment/inf-a: quota exceeded; apply Service/inf-a: boom"},
		{AppliedRevision: 2, EndpointIDs: []string{"ep-aaaaaaaaaa"}},
	}, seen)
	mu.Unlock()
	require.Equal(t, State{AppliedRevision: 2, EndpointIDs: []string{"ep-aaaaaaaaaa"}}, p.State(), "a success clears the apply error")

	hub.mu.Lock()
	r, gap := hub.reqs[0], hub.times[3].Sub(hub.times[2])
	hub.mu.Unlock()
	require.GreaterOrEqual(t, gap, 20*time.Millisecond, "a failed apply waits before polling again")
	require.Equal(t, "v0.1.0-test", r.Header.Get("X-Hub-Agent-Version"))
	require.Equal(t, "v0.6.0", r.Header.Get("X-Hub-API-Version"))
	require.Equal(t, "gpucloud-agent/v0.1.0-test", r.Header.Get("User-Agent"))

	cancel() // while the hub holds the fifth poll
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelling the context did not stop the poller")
	}
}

func TestPollerBacksOffOnErrors(t *testing.T) {
	hub := newFakeHub(t,
		hubReply{status: http.StatusServiceUnavailable, body: `{"error":"database is not reachable","code":"unavailable"}`},
		hubReply{status: http.StatusOK, body: `{"revision":`}, // not JSON
		hubReply{status: http.StatusInternalServerError, body: "oops"},
		hubReply{status: http.StatusOK, state: state(t, 7)},
	)
	url, ca := hub.startTLS(t)
	applier := &fakeApplier{}
	logs := &syncBuffer{}
	p := newTestPoller(t, hub, url, transport(t, ca), applier, nil, logs)
	runPoller(t, p)

	hub.wait(t, 5)
	require.Equal(t, []int64{7}, applier.revisions(), "errors are never applied")
	require.Equal(t, int64(7), p.State().AppliedRevision)

	hub.mu.Lock()
	times := append([]time.Time(nil), hub.times...)
	hub.mu.Unlock()
	// 20 ms, 40 ms, 40 ms (max), each -20 % jitter at worst.
	require.GreaterOrEqual(t, times[1].Sub(times[0]), 16*time.Millisecond)
	require.GreaterOrEqual(t, times[2].Sub(times[1]), 32*time.Millisecond)
	require.GreaterOrEqual(t, times[3].Sub(times[2]), 32*time.Millisecond)

	out := logs.String()
	require.Contains(t, out, "database is not reachable")
	require.Contains(t, out, "decode desired state")
	require.Contains(t, out, "poll succeeded again")
	require.NotContains(t, out, hub.token, "the token is never logged")
}

func TestPollerTokenRejected(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	logs := &syncBuffer{}
	p := newTestPoller(t, hub, url, transport(t, ca), &fakeApplier{}, nil, logs)
	p.token = ids.NewToken() // not the cluster's

	_, err := p.poll(context.Background())
	require.ErrorIs(t, err, ErrTokenRejected)

	runPoller(t, p)
	require.Eventually(t, func() bool { return strings.Count(logs.String(), "token rejected") >= 2 }, 5*time.Second, 5*time.Millisecond)
	require.NotContains(t, logs.String(), p.token)
}

// A poll the hub answers at once (a hub bug) doesn't spin.
func TestPollerMinInterval(t *testing.T) {
	replies := make([]hubReply, 100)
	for i := range replies {
		replies[i] = hubReply{status: http.StatusNoContent}
	}
	hub := newFakeHub(t, replies...)
	url, ca := hub.startTLS(t)
	p := newTestPoller(t, hub, url, transport(t, ca), &fakeApplier{}, nil, nil)
	p.minPollInterval = 50 * time.Millisecond
	cancel, _ := runPoller(t, p)
	time.Sleep(220 * time.Millisecond)
	cancel()
	require.LessOrEqual(t, hub.count(), 6)
	require.GreaterOrEqual(t, hub.count(), 2)
}

func TestPollerStopsWhileWaitingToRetry(t *testing.T) {
	hub := newFakeHub(t, hubReply{status: http.StatusOK, state: state(t, 1)})
	url, ca := hub.startTLS(t)
	applier := &fakeApplier{fail: func(api.DesiredState, int) error { return errors.New("boom") }}
	p := newTestPoller(t, hub, url, transport(t, ca), applier, nil, nil)
	p.applyRetry = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	require.Eventually(t, func() bool { return p.State().ApplyError == "boom" }, 5*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("poller did not stop")
	}
	require.Equal(t, int64(0), p.State().AppliedRevision)
}

// An apply cut short by shutdown is not recorded as an apply error.
func TestPollerIgnoresApplyCancelledByShutdown(t *testing.T) {
	hub := newFakeHub(t, hubReply{status: http.StatusOK, state: state(t, 1)})
	url, ca := hub.startTLS(t)
	ctx, cancel := context.WithCancel(context.Background())
	called := make(chan struct{})
	a := applyFunc(func(ctx context.Context, _ api.DesiredState) error {
		close(called)
		cancel()
		return ctx.Err()
	})
	var notified atomic.Bool
	p := newTestPoller(t, hub, url, transport(t, ca), a, func() { notified.Store(true) }, nil)
	p.Run(ctx)
	<-called
	require.Equal(t, State{}, p.State())
	require.False(t, notified.Load())
}

type applyFunc func(context.Context, api.DesiredState) error

func (f applyFunc) Apply(ctx context.Context, st api.DesiredState) error { return f(ctx, st) }

// The real applier behind the poller, against a fake dynamic client.
func TestPollerAppliesToCluster(t *testing.T) {
	hub := newFakeHub(t, hubReply{status: http.StatusOK, state: state(t, 4)})
	url, ca := hub.startTLS(t)
	c := newFakeDynamic(deployment("inf-old", "ep-oooooooooo"))
	p := newTestPoller(t, hub, url, transport(t, ca), NewApplier(c, ns, nil), nil, nil)
	runPoller(t, p)
	hub.wait(t, 2)
	require.Equal(t, State{AppliedRevision: 4, EndpointIDs: []string{"ep-aaaaaaaaaa"}}, p.State())
	require.True(t, exists(t, c, deployGVR, ns, "inf-a"))
	require.True(t, exists(t, c, svcGVR, ns, "inf-a"))
	require.False(t, exists(t, c, deployGVR, ns, "inf-old"))
}

func TestPollErrors(t *testing.T) {
	ctx := context.Background()

	// Certificate verification is never skipped: without the hub's CA the
	// poll fails.
	hub := newFakeHub(t, hubReply{status: http.StatusOK, state: state(t, 1)})
	url, _ := hub.startTLS(t)
	p := newTestPoller(t, hub, url, transport(t, nil), &fakeApplier{}, nil, nil)
	_, err := p.poll(ctx)
	require.ErrorContains(t, err, "certificate")
	require.Zero(t, hub.count())

	for name, reply := range map[string]hubReply{
		"redirect not followed": {status: http.StatusFound, body: ""},
		"negative revision":     {status: http.StatusOK, body: `{"revision":-1,"namespace":"hub-workloads","objects":[]}`},
		"too large":             {status: http.StatusOK, body: `{"revision":1,"objects":["` + strings.Repeat("a", maxDesiredBytes) + `"]}`},
	} {
		t.Run(name, func(t *testing.T) {
			hub := newFakeHub(t, reply)
			url, ca := hub.startTLS(t)
			p := newTestPoller(t, hub, url, transport(t, ca), &fakeApplier{}, nil, nil)
			st, err := p.poll(ctx)
			require.Error(t, err)
			require.Nil(t, st)
		})
	}

	hub = newFakeHub(t, hubReply{status: http.StatusNoContent})
	url, ca := hub.startTLS(t)
	p = newTestPoller(t, hub, url, transport(t, ca), &fakeApplier{}, nil, nil)
	st, err := p.poll(ctx)
	require.NoError(t, err)
	require.Nil(t, st, "204: nothing new")
}

func TestNewPoller(t *testing.T) {
	tr := transport(t, nil)
	ok := PollerOptions{HubURL: "https://hub.example.test", ClusterID: ids.NewClusterID(), Token: ids.NewToken(), Transport: tr, Applier: &fakeApplier{}}
	p, err := NewPoller(ok)
	require.NoError(t, err)
	require.Equal(t, "https://hub.example.test/agent/v1/desired", p.url)

	for name, mod := range map[string]func(o *PollerOptions){
		"plain http":   func(o *PollerOptions) { o.HubURL = "http://hub.example.test" },
		"no transport": func(o *PollerOptions) { o.Transport = nil },
		"no applier":   func(o *PollerOptions) { o.Applier = nil },
		"no token":     func(o *PollerOptions) { o.Token = "" },
		"no cluster":   func(o *PollerOptions) { o.ClusterID = "" },
	} {
		t.Run(name, func(t *testing.T) {
			o := ok
			mod(&o)
			_, err := NewPoller(o)
			require.Error(t, err)
		})
	}

	o := ok
	o.HubURL, o.AllowInsecureHTTP = "http://hub.example.test", true
	_, err = NewPoller(o)
	require.NoError(t, err, "plain http only with the explicit test option")
}

func TestApplyErrorText(t *testing.T) {
	require.Equal(t, "a; b", applyErrorText(errors.Join(errors.New("a"), errors.New("b"))))
	long := applyErrorText(errors.New(strings.Repeat("é", MaxApplyErrorBytes)))
	require.LessOrEqual(t, len(long), MaxApplyErrorBytes)
	require.True(t, strings.HasSuffix(long, "..."))
	require.True(t, strings.HasPrefix(long, "éé"))
}

func TestAPIErrorText(t *testing.T) {
	require.Equal(t, "nope", apiErrorText([]byte(`{"error":"nope","code":"x"}`)))
	require.Equal(t, "plain text", apiErrorText([]byte("  plain text\n")))
	require.Len(t, apiErrorText(bytes.Repeat([]byte("a"), 300)), 203)
}
