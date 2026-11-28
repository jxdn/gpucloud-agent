package status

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
	"github.com/jxdn/gpucloud-api/tunnel"
	"github.com/stretchr/testify/require"

	"github.com/jxdn/gpucloud-agent/internal/config"
)

// fakeHub is a stand-in for the hub's POST /agent/v1/status: it checks the
// agent auth headers like the hub does and records every accepted report.
type fakeHub struct {
	t         *testing.T
	clusterID string
	token     string

	mu      sync.Mutex
	reports []api.AgentStatus
	headers []http.Header
	fail    int // answer 503 to this many accepted requests first
	got     chan struct{}
}

func newFakeHub(t *testing.T) *fakeHub {
	return &fakeHub{t: t, clusterID: ids.NewClusterID(), token: ids.NewToken(), got: make(chan struct{}, 100)}
}

func (h *fakeHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != StatusPath {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+h.token || r.Header.Get(tunnel.HeaderClusterID) != h.clusterID {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var st api.AgentStatus
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&st); err != nil {
		h.t.Errorf("fake hub: bad body: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	failing := h.fail > 0
	if failing {
		h.fail--
	} else {
		h.reports = append(h.reports, st)
		h.headers = append(h.headers, r.Header.Clone())
	}
	h.mu.Unlock()
	if failing {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"database is not reachable","code":"unavailable"}`))
		return
	}
	w.WriteHeader(http.StatusNoContent)
	h.got <- struct{}{}
}

func (h *fakeHub) setFail(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fail = n
}

// last returns the latest accepted report and its headers.
func (h *fakeHub) last() (api.AgentStatus, http.Header) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.reports[len(h.reports)-1], h.headers[len(h.headers)-1]
}

func (h *fakeHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.reports)
}

func (h *fakeHub) wait(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for h.count() < n {
		select {
		case <-h.got:
		case <-deadline:
			t.Fatalf("hub got %d reports, want %d", h.count(), n)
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

func (h *fakeHub) opts(url string, tr http.RoundTripper) ReporterOptions {
	return ReporterOptions{HubURL: url, ClusterID: h.clusterID, Token: h.token, AgentVersion: "v0.1.0-test", APIVersion: "v0.6.0", Transport: tr}
}

// The T06 integration test: the reporter with a fake clientset posts real
// cluster facts over TLS, trusting the hub only through the CA pool.
func TestReportOverTLS(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	cs := fakeCluster("v1.34.2", node("gpu-1", "4"), node("cpu-1", ""))

	r, err := NewReporter(hub.opts(url, transport(t, ca)), NewCollector(cs, testNS, "v0.1.0-test"))
	require.NoError(t, err)
	require.NoError(t, r.Report(context.Background()))

	require.Equal(t, 1, hub.count())
	st, h := hub.last()
	require.Equal(t, api.AgentStatus{
		AgentVersion: "v0.1.0-test", KubernetesVersion: "v1.34.2", NodeCount: 2, GPUAllocatable: 4,
		Endpoints: []api.EndpointStatus{}, PresentEndpointIDs: []string{},
	}, st)
	require.Equal(t, "application/json", h.Get("Content-Type"))
	require.Equal(t, "v0.1.0-test", h.Get(tunnel.HeaderAgentVersion))
	require.Equal(t, "v0.6.0", h.Get(tunnel.HeaderAPIVersion))
	require.Equal(t, "gpucloud-agent/v0.1.0-test", h.Get("User-Agent"))
}

// TestReportUnknownAPIVersion: a workspace build doesn't know its
// gpucloud-api version and sends no X-Hub-API-Version header (spec 11 §5).
func TestReportUnknownAPIVersion(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	opts := hub.opts(url, transport(t, ca))
	opts.APIVersion = ""

	r, err := NewReporter(opts, NewCollector(fakeCluster("v1.34.2"), testNS, "v0.1.0-test"))
	require.NoError(t, err)
	require.NoError(t, r.Report(context.Background()))

	_, h := hub.last()
	require.NotContains(t, h, tunnel.HeaderAPIVersion)
	require.Equal(t, "v0.1.0-test", h.Get(tunnel.HeaderAgentVersion))
}

// TestReportEndpoints: endpoint statuses and present endpoint IDs reach the
// hub, and the hub's validation accepts them (spec 09 §9.3).
func TestReportEndpoints(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	cs := fakeCluster("v1.34.2")
	require.NoError(t, cs.Tracker().Add(managedDeployment(testNS, "inf-a", "ep-aaaaaaaaaa", 1, 1)))
	require.NoError(t, cs.Tracker().Add(managedDeployment(testNS, "inf-old", "ep-dddddddddd", 1, 1)))
	src := NewCollector(cs, testNS, "dev").WithSync(fixedSync{AppliedRevision: 3, EndpointIDs: []string{"ep-aaaaaaaaaa", "ep-bbbbbbbbbb"}})

	r, err := NewReporter(hub.opts(url, transport(t, ca)), src)
	require.NoError(t, err)
	require.NoError(t, r.Report(context.Background()))
	st, _ := hub.last()
	require.Equal(t, int64(3), st.AppliedRevision)
	require.Equal(t, []string{"ep-aaaaaaaaaa", "ep-dddddddddd"}, st.PresentEndpointIDs)
	require.Equal(t, []api.EndpointStatus{
		{ID: "ep-aaaaaaaaaa", Phase: api.PhaseReady, Replicas: 1, ReadyReplicas: 1},
		{ID: "ep-bbbbbbbbbb", Phase: api.PhaseDeploying, Message: "creating deployment"},
	}, st.Endpoints)
	require.NoError(t, st.Validate())
}

func TestReportNeedsTheCA(t *testing.T) {
	hub := newFakeHub(t)
	url, _ := hub.startTLS(t)
	r, err := NewReporter(hub.opts(url, transport(t, nil)), NewCollector(fakeCluster("v1.34.2"), testNS, "dev"))
	require.NoError(t, err)
	err = r.Report(context.Background())
	require.ErrorContains(t, err, "certificate")
	require.Zero(t, hub.count())
}

func TestPlainHTTPNeedsOptIn(t *testing.T) {
	hub := newFakeHub(t)
	srv := httptest.NewServer(hub)
	t.Cleanup(srv.Close)
	src := NewCollector(fakeCluster("v1.34.2"), testNS, "dev")

	_, err := NewReporter(hub.opts(srv.URL, http.DefaultTransport), src)
	require.ErrorContains(t, err, "must use https://")

	o := hub.opts(srv.URL, http.DefaultTransport)
	o.AllowInsecureHTTP = true
	r, err := NewReporter(o, src)
	require.NoError(t, err)
	require.NoError(t, r.Report(context.Background()))
	require.Equal(t, 1, hub.count())
}

func TestNewReporterChecksOptions(t *testing.T) {
	hub := newFakeHub(t)
	src := NewCollector(fakeCluster("v1.34.2"), testNS, "dev")
	good := hub.opts("https://hub.example.test", http.DefaultTransport)

	o := good
	o.Transport = nil
	_, err := NewReporter(o, src)
	require.ErrorContains(t, err, "transport")

	_, err = NewReporter(good, nil)
	require.ErrorContains(t, err, "source")

	o = good
	o.Token = ""
	_, err = NewReporter(o, src)
	require.ErrorContains(t, err, "token")

	o = good
	o.HubURL = "https://hub.example.test/prefix"
	_, err = NewReporter(o, src)
	require.ErrorContains(t, err, "hub URL")

	r, err := NewReporter(good, src)
	require.NoError(t, err)
	require.Equal(t, DefaultInterval, r.interval)
	require.Equal(t, "https://hub.example.test/agent/v1/status", r.url)
}

func TestReportErrors(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	src := NewCollector(fakeCluster("v1.34.2"), testNS, "dev")

	// Wrong token: 401 is ErrTokenRejected.
	o := hub.opts(url, transport(t, ca))
	o.Token = ids.NewToken()
	r, err := NewReporter(o, src)
	require.NoError(t, err)
	require.ErrorIs(t, r.Report(context.Background()), ErrTokenRejected)

	// Wrong cluster ID: also 401.
	o = hub.opts(url, transport(t, ca))
	o.ClusterID = ids.NewClusterID()
	r, err = NewReporter(o, src)
	require.NoError(t, err)
	require.ErrorIs(t, r.Report(context.Background()), ErrTokenRejected)

	// A hub error quotes the APIError message.
	hub.setFail(1)
	r, err = NewReporter(hub.opts(url, transport(t, ca)), src)
	require.NoError(t, err)
	err = r.Report(context.Background())
	require.ErrorContains(t, err, "503")
	require.ErrorContains(t, err, "database is not reachable")
	require.Zero(t, hub.count())
}

func TestReportDoesNotFollowRedirects(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "http://elsewhere.example.test/steal", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	hub := newFakeHub(t)
	r, err := NewReporter(hub.opts(srv.URL, transport(t, ca)), NewCollector(fakeCluster("v1.34.2"), testNS, "dev"))
	require.NoError(t, err)
	err = r.Report(context.Background())
	require.ErrorContains(t, err, "307")
	require.Equal(t, int32(1), hits.Load())
}

type failingSource struct{ err error }

func (f failingSource) Collect(context.Context) (api.AgentStatus, error) {
	return api.AgentStatus{}, f.err
}

func TestCollectFailureDoesNotPost(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	boom := errors.New("apiserver unreachable")
	r, err := NewReporter(hub.opts(url, transport(t, ca)), failingSource{boom})
	require.NoError(t, err)
	require.ErrorIs(t, r.Report(context.Background()), boom)
	require.Zero(t, hub.count())
}

// runReporter starts r.Run and stops it when the test ends.
func runReporter(t *testing.T, r *Reporter) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Run did not stop")
		}
	})
}

func TestRunReportsPeriodically(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	o := hub.opts(url, transport(t, ca))
	o.Interval = 10 * time.Millisecond
	r, err := NewReporter(o, NewCollector(fakeCluster("v1.34.2"), testNS, "dev"))
	require.NoError(t, err)
	runReporter(t, r)
	hub.wait(t, 3)
}

func TestRunBacksOffThenRecovers(t *testing.T) {
	hub := newFakeHub(t)
	hub.setFail(3)
	url, ca := hub.startTLS(t)
	var logs syncBuffer
	o := hub.opts(url, transport(t, ca))
	o.Interval = time.Hour
	o.Log = slog.New(slog.NewTextHandler(&logs, nil))
	r, err := NewReporter(o, NewCollector(fakeCluster("v1.34.2"), testNS, "dev"))
	require.NoError(t, err)
	r.minBackoff, r.maxBackoff = time.Millisecond, 4*time.Millisecond
	runReporter(t, r)
	hub.wait(t, 1)
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "status report succeeded again") },
		5*time.Second, time.Millisecond)
	require.Equal(t, 3, strings.Count(logs.String(), "status report failed"))
	require.NotContains(t, logs.String(), hub.token)
}

func TestRunRetriesSlowlyWhenRejected(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	var logs syncBuffer
	o := hub.opts(url, transport(t, ca))
	o.Token = ids.NewToken() // rejected
	o.Log = slog.New(slog.NewTextHandler(&logs, nil))
	r, err := NewReporter(o, NewCollector(fakeCluster("v1.34.2"), testNS, "dev"))
	require.NoError(t, err)
	r.rejectedRetry = 5 * time.Millisecond
	runReporter(t, r)
	require.Eventually(t, func() bool {
		return bytes.Count([]byte(logs.String()), []byte("token rejected")) >= 2
	}, 5*time.Second, 5*time.Millisecond)
	require.Contains(t, logs.String(), "re-install the agent from the portal")
	require.NotContains(t, logs.String(), o.Token)
}

func TestTriggerReportsNow(t *testing.T) {
	hub := newFakeHub(t)
	url, ca := hub.startTLS(t)
	o := hub.opts(url, transport(t, ca))
	o.Interval = time.Hour
	r, err := NewReporter(o, NewCollector(fakeCluster("v1.34.2"), testNS, "dev"))
	require.NoError(t, err)
	runReporter(t, r)
	hub.wait(t, 1)
	r.Trigger()
	r.Trigger() // merged with the first: never blocks
	hub.wait(t, 2)
}

func TestAPIErrorText(t *testing.T) {
	require.Equal(t, "nope", apiErrorText([]byte(`{"error":"nope","code":"x"}`)))
	require.Equal(t, "plain text", apiErrorText([]byte("  plain text\n")))
	long := bytes.Repeat([]byte("a"), 300)
	require.Len(t, apiErrorText(long), 203)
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
