// Package handler is the agent's HTTP API, served to the hub inside the
// tunnel (spec 09 §9.7): /healthz and /svc/. The /k8s/ proxy arrives in T08.
package handler

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/jxdn/gpucloud-api/api"
)

// Error codes the agent answers with.
const (
	codeBadRequest = "bad_request"
	codeBadGateway = "bad_gateway"
)

// Options configure the handler.
type Options struct {
	// Namespace is HUB_WORKLOADS_NAMESPACE: the only namespace /svc/ reaches.
	Namespace string

	// ServiceTarget returns the host:port to dial for a service. nil =
	// "<service>.<namespace>.svc:<port>" (cluster DNS). Tests point it at an
	// httptest backend.
	ServiceTarget func(namespace, service string, port int) string

	Logger *slog.Logger // nil = discard
}

// New returns the agent's handler.
func New(opts Options) http.Handler {
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	target := opts.ServiceTarget
	if target == nil {
		target = clusterDNSTarget
	}
	svc := &svcProxy{
		namespace: opts.Namespace,
		target:    target,
		log:       log,
		transport: serviceTransport(),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/svc/", svc)
	return mux
}

// serviceTransport carries /svc/ requests to in-cluster services. It never
// uses HTTPS_PROXY: that setting is for reaching the hub, and cluster
// services are reached directly.
func serviceTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.IdleConnTimeout = 90 * time.Second
	return t
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(api.APIError{Error: msg, Code: code})
}
