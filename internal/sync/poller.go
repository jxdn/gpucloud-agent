// Package sync keeps the cluster in line with the hub's desired state (spec
// 09 §9.2, §9.5, spec 13 §4.2): it long-polls GET /agent/v1/desired,
// server-side applies the objects it receives (endpoints in the workloads
// namespace, GPU pods in per-user hub-u-* namespaces), restarts pods,
// prunes the managed objects that are no longer wanted, and carries out
// tombstones for PVCs and namespaces.
package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/tunnel"

	"github.com/jxdn/gpucloud-agent/internal/backoff"
	"github.com/jxdn/gpucloud-agent/internal/config"
)

// DesiredPath is the hub's long-poll route (spec 09 §7.1, §9.2).
const DesiredPath = "/agent/v1/desired"

// Timing (spec 09 §9.2). The hub holds a poll for up to 25 s.
const (
	pollTimeout     = 40 * time.Second // whole request, longer than the hub's hold
	minPollInterval = time.Second      // between poll starts, even if the hub answers at once
	applyRetry      = 10 * time.Second // after a failed apply
	minBackoff      = 2 * time.Second  // after a failed poll, doubling
	maxBackoff      = 30 * time.Second
	rejectedRetry   = 60 * time.Second // after a 401: the token won't fix itself

	maxDesiredBytes = 16 << 20 // a desired state larger than this is a hub bug
	maxErrorBody    = 4 << 10
	// MaxApplyErrorBytes caps State.ApplyError; the hub keeps 4096 bytes.
	MaxApplyErrorBytes = 4096
)

// ErrTokenRejected means the hub answered 401: the agent token or cluster ID
// is wrong, usually because the cluster was deleted or re-created.
var ErrTokenRejected = errors.New("token rejected: re-install the agent from the portal")

// StateApplier applies one desired state; *Applier is the real one.
type StateApplier interface {
	Apply(ctx context.Context, st api.DesiredState) error
}

// State is what the poller last did, for the status report (spec 09 §9.3).
type State struct {
	// AppliedRevision is the revision of the last desired state that was
	// applied in full; 0 before the first one.
	AppliedRevision int64
	// ApplyError describes the last apply attempt's failures; empty after a
	// full success.
	ApplyError string
	// EndpointIDs are the endpoint IDs in the last fully applied desired
	// state, sorted.
	EndpointIDs []string
	// Pods are the GPU pods in the last fully applied desired state, sorted
	// by ID (spec 13 §4.4).
	Pods []PodRef
}

// PollerOptions configure a Poller.
type PollerOptions struct {
	HubURL       string // scheme://host[:port]; https unless AllowInsecureHTTP
	ClusterID    string
	Token        string // the agent token; never logged
	AgentVersion string
	APIVersion   string // gpucloud-api version built in (version.APIVersion); "" = unknown, header omitted

	// Transport carries the requests. Use config.Config.HubTransport, which
	// trusts HUB_CA_PEM and honours HTTPS_PROXY. Required.
	Transport http.RoundTripper

	// AllowInsecureHTTP permits an http:// HubURL. Only Go tests set it.
	AllowInsecureHTTP bool

	Applier StateApplier // required

	// OnApplied, if set, is called after every apply attempt (the reporter's
	// Trigger: spec 09 §9.3 reports right after each apply).
	OnApplied func()

	Log *slog.Logger // nil = discard
}

// Poller long-polls the hub for the desired state and applies it.
type Poller struct {
	client       *http.Client
	url          string
	clusterID    string
	token        string
	agentVersion string
	apiVersion   string
	applier      StateApplier
	onApplied    func()
	log          *slog.Logger

	mu    sync.Mutex
	state State

	minPollInterval, applyRetry, minBackoff, maxBackoff, rejectedRetry time.Duration
}

// NewPoller checks the options and returns a Poller.
func NewPoller(opts PollerOptions) (*Poller, error) {
	hubURL, err := config.CheckHubURL(opts.HubURL, opts.AllowInsecureHTTP)
	if err != nil {
		return nil, fmt.Errorf("sync: hub URL: %w", err)
	}
	switch {
	case opts.Transport == nil:
		return nil, errors.New("sync: a transport is required")
	case opts.Applier == nil:
		return nil, errors.New("sync: an applier is required")
	case opts.ClusterID == "" || opts.Token == "":
		return nil, errors.New("sync: cluster ID and token are required")
	}
	log := opts.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	onApplied := opts.OnApplied
	if onApplied == nil {
		onApplied = func() {}
	}
	return &Poller{
		client: &http.Client{
			Transport: opts.Transport,
			Timeout:   pollTimeout,
			// The agent API never redirects. Following one could leave HTTPS
			// or send the token somewhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		url:             hubURL + DesiredPath,
		clusterID:       opts.ClusterID,
		token:           opts.Token,
		agentVersion:    opts.AgentVersion,
		apiVersion:      opts.APIVersion,
		applier:         opts.Applier,
		onApplied:       onApplied,
		log:             log,
		minPollInterval: minPollInterval,
		applyRetry:      applyRetry,
		minBackoff:      minBackoff,
		maxBackoff:      maxBackoff,
		rejectedRetry:   rejectedRetry,
	}, nil
}

// State returns what the poller last did. Safe for concurrent use.
func (p *Poller) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.state
	st.EndpointIDs = append([]string(nil), st.EndpointIDs...)
	st.Pods = append([]PodRef(nil), st.Pods...)
	return st
}

// Run polls and applies until ctx is cancelled (spec 09 §9.2). After a 200
// it applies the state; lastApplied moves only when the whole apply
// succeeded, otherwise it polls again after 10 s. A 204 polls again at once.
// Failed polls back off 2 s doubling to 30 s (±20 %), and a rejected token is
// retried every 60 s.
func (p *Poller) Run(ctx context.Context) {
	var bo time.Duration
	failing := false
	for {
		started := time.Now()
		st, err := p.poll(ctx)
		if ctx.Err() != nil {
			return
		}
		var wait time.Duration
		switch {
		case errors.Is(err, ErrTokenRejected):
			p.log.Error("desired state: token rejected: re-install the agent from the portal",
				slog.String("cluster_id", p.clusterID), slog.Duration("retry_in", p.rejectedRetry))
			failing, bo, wait = true, 0, p.rejectedRetry
		case err != nil:
			bo = backoff.Next(bo, p.minBackoff, p.maxBackoff)
			wait = backoff.Jitter(bo)
			p.log.Warn("desired state poll failed", slog.Any("error", err), slog.Duration("retry_in", wait))
			failing = true
		default:
			if failing {
				p.log.Info("desired state poll succeeded again")
			}
			failing, bo = false, 0
			if st != nil && !p.apply(ctx, *st) {
				wait = p.applyRetry
			}
			if ctx.Err() != nil {
				return
			}
			wait = max(wait, p.minPollInterval-time.Since(started))
		}
		if wait <= 0 {
			continue
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// apply applies st and records the outcome. It reports whether the whole
// state was applied. An apply cut short by ctx is not recorded.
func (p *Poller) apply(ctx context.Context, st api.DesiredState) bool {
	err := p.applier.Apply(ctx, st)
	if ctx.Err() != nil {
		return false
	}
	p.mu.Lock()
	if err == nil {
		p.state = State{AppliedRevision: st.Revision, EndpointIDs: endpointIDs(st), Pods: podRefs(st)}
	} else {
		p.state.ApplyError = applyErrorText(err)
	}
	applied := p.state.AppliedRevision
	p.mu.Unlock()

	if err == nil {
		p.log.Info("desired state applied", slog.Int64("revision", st.Revision), slog.Int("objects", len(st.Objects)))
	} else {
		p.log.Warn("desired state apply failed", slog.Int64("revision", st.Revision),
			slog.Int64("applied_revision", applied), slog.Any("error", err), slog.Duration("retry_in", p.applyRetry))
	}
	p.onApplied()
	return err == nil
}

// poll asks the hub for the desired state once. It returns nil, nil when the
// hub has nothing newer (204).
func (p *Poller) poll(ctx context.Context) (*api.DesiredState, error) {
	p.mu.Lock()
	rev := p.state.AppliedRevision
	p.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+"?revision="+strconv.FormatInt(rev, 10), nil)
	if err != nil {
		return nil, fmt.Errorf("sync: new request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+p.token)
	req.Header.Set(tunnel.HeaderClusterID, p.clusterID)
	req.Header.Set(tunnel.HeaderAgentVersion, p.agentVersion)
	if p.apiVersion != "" {
		req.Header.Set(tunnel.HeaderAPIVersion, p.apiVersion)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "gpucloud-agent/"+p.agentVersion)

	resp, err := p.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("sync: get desired state: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxDesiredBytes+1))
		if err != nil {
			return nil, fmt.Errorf("sync: read desired state: %w", err)
		}
		if len(data) > maxDesiredBytes {
			return nil, fmt.Errorf("sync: desired state is larger than %d bytes", maxDesiredBytes)
		}
		var st api.DesiredState
		if err := json.Unmarshal(data, &st); err != nil {
			return nil, fmt.Errorf("sync: decode desired state: %w", err)
		}
		if st.Revision < 0 {
			return nil, fmt.Errorf("sync: desired state has negative revision %d", st.Revision)
		}
		return &st, nil
	case http.StatusNoContent:
		return nil, nil
	case http.StatusUnauthorized:
		return nil, ErrTokenRejected
	default:
		data, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		return nil, fmt.Errorf("sync: hub answered %s: %s", resp.Status, apiErrorText(data))
	}
}

// applyErrorText flattens err to one line of at most MaxApplyErrorBytes.
func applyErrorText(err error) string {
	s := strings.ReplaceAll(err.Error(), "\n", "; ")
	if len(s) <= MaxApplyErrorBytes {
		return s
	}
	s = s[:MaxApplyErrorBytes-3]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s + "..."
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
