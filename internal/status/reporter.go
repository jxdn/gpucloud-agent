package status

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/jxdn/gpucloud-api/api"

	"github.com/jxdn/gpucloud-agent/internal/config"
)

// Reporting cadence (spec 09 §9.1-§9.3).
const (
	DefaultInterval = 15 * time.Second // between successful reports
	StatusPath      = "/agent/v1/status"

	reportTimeout = 10 * time.Second // collect + POST
	minBackoff    = 2 * time.Second  // first retry after a failure, doubling
	maxBackoff    = 30 * time.Second
	rejectedRetry = 60 * time.Second // after a 401: the token won't fix itself
	maxErrorBody  = 4 << 10
)

// Headers the hub's agent auth reads (spec 09 §7.1, §9.1).
const (
	HeaderClusterID    = "X-Hub-Cluster-ID"
	HeaderAgentVersion = "X-Hub-Agent-Version"
)

// ErrTokenRejected means the hub answered 401: the agent token or cluster ID
// is wrong, usually because the cluster was deleted or re-created.
var ErrTokenRejected = errors.New("token rejected: re-install the agent from the portal")

// Source produces a status report; *Collector is the real one.
type Source interface {
	Collect(ctx context.Context) (api.AgentStatus, error)
}

// ReporterOptions configure a Reporter.
type ReporterOptions struct {
	HubURL       string // scheme://host[:port]; https unless AllowInsecureHTTP
	ClusterID    string
	Token        string // the agent token; never logged
	AgentVersion string

	// Transport carries the requests. Use config.Config.HubTransport, which
	// trusts HUB_CA_PEM and honours HTTPS_PROXY. Required.
	Transport http.RoundTripper

	// AllowInsecureHTTP permits an http:// HubURL. Only Go tests set it.
	AllowInsecureHTTP bool

	Interval time.Duration // 0 = DefaultInterval
	Log      *slog.Logger  // nil = discard
}

// Reporter posts the agent's status to the hub every Interval, immediately
// when triggered, and backs off after failures.
type Reporter struct {
	src          Source
	client       *http.Client
	url          string
	clusterID    string
	token        string
	agentVersion string
	log          *slog.Logger
	trigger      chan struct{}

	interval, minBackoff, maxBackoff, rejectedRetry time.Duration
}

// NewReporter checks the options and returns a Reporter.
func NewReporter(opts ReporterOptions, src Source) (*Reporter, error) {
	hubURL, err := config.CheckHubURL(opts.HubURL, opts.AllowInsecureHTTP)
	if err != nil {
		return nil, fmt.Errorf("status: hub URL: %w", err)
	}
	if opts.Transport == nil {
		return nil, errors.New("status: a transport is required")
	}
	if src == nil {
		return nil, errors.New("status: a source is required")
	}
	if opts.ClusterID == "" || opts.Token == "" {
		return nil, errors.New("status: cluster ID and token are required")
	}
	log := opts.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	return &Reporter{
		src: src,
		client: &http.Client{
			Transport: opts.Transport,
			Timeout:   reportTimeout,
			// The agent API never redirects. Following one could leave HTTPS
			// or send the token somewhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		url:           hubURL + StatusPath,
		clusterID:     opts.ClusterID,
		token:         opts.Token,
		agentVersion:  opts.AgentVersion,
		log:           log,
		trigger:       make(chan struct{}, 1),
		interval:      interval,
		minBackoff:    minBackoff,
		maxBackoff:    maxBackoff,
		rejectedRetry: rejectedRetry,
	}, nil
}

// Trigger asks Run to report now instead of waiting (spec 09 §9.3: right after
// each apply). It never blocks; triggers while one is pending are merged.
func (r *Reporter) Trigger() {
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

// Run reports until ctx is cancelled: every interval after a success,
// after 2 s doubling to 30 s (±20 %) after a failure, and every 60 s while
// the hub rejects the token.
func (r *Reporter) Run(ctx context.Context) {
	var backoff time.Duration
	failing := false
	for {
		err := r.Report(ctx)
		if ctx.Err() != nil {
			return
		}
		var wait time.Duration
		switch {
		case err == nil:
			if failing {
				r.log.Info("status report succeeded again")
			}
			failing, backoff, wait = false, 0, r.interval
		case errors.Is(err, ErrTokenRejected):
			r.log.Error("status report: token rejected: re-install the agent from the portal",
				slog.String("cluster_id", r.clusterID), slog.Duration("retry_in", r.rejectedRetry))
			failing, backoff, wait = true, 0, r.rejectedRetry
		default:
			backoff = nextBackoff(backoff, r.minBackoff, r.maxBackoff)
			wait = jitter(backoff)
			r.log.Warn("status report failed", slog.Any("error", err), slog.Duration("retry_in", wait))
			failing = true
		}

		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-r.trigger:
			t.Stop()
		case <-t.C:
		}
	}
}

// Report collects the status and posts it once. A collection failure is
// returned without posting, so the hub keeps the last good facts.
func (r *Reporter) Report(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()

	st, err := r.src.Collect(ctx)
	if err != nil {
		return err
	}
	body, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("status: encode: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("status: new request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set(HeaderClusterID, r.clusterID)
	req.Header.Set(HeaderAgentVersion, r.agentVersion)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "gpucloud-agent/"+r.agentVersion)

	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("status: post: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		r.log.Debug("status reported", slog.Int("nodes", st.NodeCount), slog.Int("gpus", st.GPUAllocatable))
		return nil
	case resp.StatusCode == http.StatusUnauthorized:
		return ErrTokenRejected
	default:
		return fmt.Errorf("status: hub answered %s: %s", resp.Status, apiErrorText(data))
	}
}

// apiErrorText returns the error message of an api.APIError body, or a
// trimmed prefix of the raw body.
func apiErrorText(data []byte) string {
	var e api.APIError
	if json.Unmarshal(data, &e) == nil && e.Error != "" {
		return e.Error
	}
	s := strings.TrimSpace(string(data))
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	return s
}

// nextBackoff doubles the previous backoff within [lo, hi].
func nextBackoff(prev, lo, hi time.Duration) time.Duration {
	if prev < lo {
		return lo
	}
	return min(prev*2, hi)
}

// jitter spreads d by ±20 %, so agents restarted together don't retry in step.
func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}
