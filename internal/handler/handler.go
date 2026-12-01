// Package handler is the agent's HTTP API, served to the hub inside the
// tunnel (spec 09 §9.7): /healthz, /svc/ and the impersonating /k8s/ proxy.
package handler

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"k8s.io/client-go/rest"
)

// Error codes the agent answers with.
const (
	codeBadRequest = "bad_request"
	codeBadGateway = "bad_gateway"
)

// Options configure the handler.
type Options struct {
	// Namespace is HUB_WORKLOADS_NAMESPACE, which /svc/ reaches (as well as
	// hub-managed Services in GPU pod namespaces, through PodServices).
	Namespace string

	// ServiceTarget returns the host:port to dial for a service. nil =
	// "<service>.<namespace>.svc:<port>" (cluster DNS). Tests point it at an
	// httptest backend.
	ServiceTarget func(namespace, service string, port int) string

	// Kube is the apiserver /k8s/ forwards to, with the agent's
	// ServiceAccount credentials: the in-cluster config in production, a
	// fake apiserver in tests. Required.
	Kube *rest.Config

	// PodServices finds hub-managed Services in GPU pod namespaces for
	// /svc/ (NewPodServices). nil: /svc/ to pod namespaces answers 503.
	PodServices PodServices

	Logger *slog.Logger // nil = discard
}

// New returns the agent's handler.
func New(opts Options) (http.Handler, error) {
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
		pods:      opts.PodServices,
		target:    target,
		log:       log,
		transport: serviceTransport(),
	}
	k8s, err := newK8sProxy(opts.Kube, log)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/svc/", svc)
	mux.Handle(k8sPrefix+"/", k8s)
	return mux, nil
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
