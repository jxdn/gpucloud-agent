package handler

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/proxy"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"

	"github.com/jxdn/gpucloud-agent/internal/kubeid"
)

// Kube proxy (spec 09 §9.7, doc 10 §9.2): the hub sends /k8s/<apiserver
// path> with the caller's identity in two headers; the agent forwards to the
// apiserver with its ServiceAccount token and impersonates that identity,
// so the cluster's RBAC decides what the caller may do.
const k8sPrefix = "/k8s"

// identityUserRe is a hub user: hub:<providerId>:<username> (doc 10 §9.2).
var identityUserRe = kubeid.UserRe

// isIdentityGroup reports whether g is one of the only groups the agent
// impersonates (api.AgentKubeGroups). The install manifest binds hub:admins,
// hub:operators and hub:viewers to cluster-admin, edit and view (doc 10
// §9.3); hub:users, sent only on pod endpoints, is bound to nothing: a pod's
// owner gets access from the RoleBinding in their own namespace (spec 13
// §1.1, §3.1).
func isIdentityGroup(g string) bool {
	return slices.Contains(api.AgentKubeGroups(), g)
}

// newK8sProxy builds the /k8s/ handler for the apiserver in cfg (the
// in-cluster config in production, a fake apiserver in tests), the way
// kubectl proxy does: client-go's transport for plain requests, a separate
// upgrade transport for exec, attach and port-forward, and no buffering.
func newK8sProxy(cfg *rest.Config, log *slog.Logger) (*k8sProxy, error) {
	if cfg == nil {
		return nil, errors.New("kube proxy: no Kubernetes config")
	}
	cfg = rest.CopyConfig(cfg)
	if cfg.Insecure {
		return nil, errors.New("kube proxy: the apiserver certificate must be verified")
	}
	// The agent impersonates per request; a config-wide identity would win.
	cfg.Impersonate = rest.ImpersonationConfig{}
	// HTTPS_PROXY is for reaching the hub; the apiserver is reached directly.
	cfg.Proxy = noProxy
	cfg.Timeout = 0 // watches and logs -f run for as long as the client wants

	target, err := url.Parse(cfg.Host)
	if err != nil || target.Scheme != "https" || target.Host == "" {
		return nil, fmt.Errorf("kube proxy: apiserver host %q must be an https:// URL", cfg.Host)
	}
	target.Path = "/" // the path comes from each request (UseRequestLocation)

	rt, err := rest.TransportFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("kube proxy: apiserver transport: %w", err)
	}
	upgrade, err := upgradeTransport(cfg)
	if err != nil {
		return nil, err
	}

	h := proxy.NewUpgradeAwareHandler(target, impersonationRequired{rt}, false, false, &k8sResponder{log: log})
	h.UpgradeTransport = upgrade
	h.UseRequestLocation = true
	h.UseLocationHost = true
	h.FlushInterval = -1 // watch and logs -f must stream (spec 09 §14)
	return &k8sProxy{upstream: h, log: log}, nil
}

func noProxy(*http.Request) (*url.URL, error) { return nil, nil }

// upgradeTransport is kubectl's makeUpgradeTransport: it dials the apiserver
// with the cluster CA and writes the upgrade request with the same
// authentication headers as client-go would.
func upgradeTransport(cfg *rest.Config) (proxy.UpgradeRequestRoundTripper, error) {
	tc, err := cfg.TransportConfig()
	if err != nil {
		return nil, fmt.Errorf("kube proxy: transport config: %w", err)
	}
	tlsCfg, err := transport.TLSConfigFor(tc)
	if err != nil {
		return nil, fmt.Errorf("kube proxy: TLS config: %w", err)
	}
	if tlsCfg == nil {
		// No CA in the config: verify against the system pool. A nil config
		// would make proxy.DialURL skip verification.
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	conn := utilnet.SetOldTransportDefaults(&http.Transport{
		Proxy:           noProxy,
		TLSClientConfig: tlsCfg,
		DialContext:     (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	})
	wrappers, err := transport.HTTPWrappersForConfig(tc, proxy.MirrorRequest)
	if err != nil {
		return nil, fmt.Errorf("kube proxy: auth wrappers: %w", err)
	}
	return proxy.NewUpgradeRequestRoundTripper(conn, wrappers), nil
}

// k8sProxy serves /k8s/*.
type k8sProxy struct {
	upstream http.Handler
	log      *slog.Logger
}

func (p *k8sProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	user, group, ok := identity(r.Header)
	if !ok {
		p.log.WarnContext(r.Context(), "kube request without a valid hub identity",
			slog.String("method", r.Method), slog.String("path", r.URL.Path))
		writeError(w, http.StatusForbidden, "forbidden", "kube requests need a valid hub identity")
		return
	}

	out := r.Clone(r.Context())
	h := out.Header
	for k := range h {
		ck := http.CanonicalHeaderKey(k)
		if ck == "Authorization" || ck == "Proxy-Authorization" || ck == "Cookie" ||
			strings.HasPrefix(ck, "Impersonate-") || strings.HasPrefix(ck, "X-Hub-Identity-") {
			h.Del(k)
		}
	}
	// The reverse proxy drops every header that Connection names, which
	// would let "Connection: Impersonate-User" remove the impersonation and
	// run the request as the agent itself. Keep only what an upgrade needs.
	if isUpgrade(r.Header) {
		h.Set("Connection", "Upgrade")
	} else {
		h.Del("Connection")
	}
	h.Del("Proxy-Connection")
	h.Set("Impersonate-User", user)
	h.Set("Impersonate-Group", group)

	out.URL.Path = apiPath(r.URL.Path)
	if r.URL.RawPath != "" {
		out.URL.RawPath = apiPath(r.URL.RawPath)
	}
	out.RequestURI = ""
	p.upstream.ServeHTTP(w, out)
}

// identity returns the impersonated user and group, if the request carries
// exactly one valid value of each.
func identity(h http.Header) (user, group string, ok bool) {
	users, groups := h.Values(api.HeaderIdentityUser), h.Values(api.HeaderIdentityGroup)
	if len(users) != 1 || len(groups) != 1 {
		return "", "", false
	}
	if !identityUserRe.MatchString(users[0]) || !isIdentityGroup(groups[0]) {
		return "", "", false
	}
	return users[0], groups[0], true
}

// isUpgrade reports whether Connection asks for an upgrade. Whatever it
// says, ServeHTTP rewrites Connection to match, so the upstream handler
// reaches the same verdict.
func isUpgrade(h http.Header) bool {
	for _, v := range h.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
				return true
			}
		}
	}
	return false
}

// apiPath is the apiserver path of a /k8s/... path.
func apiPath(p string) string {
	rest := strings.TrimPrefix(p, k8sPrefix)
	if rest == "" {
		return "/"
	}
	return rest
}

// impersonationRequired refuses to send a request without impersonation:
// the agent's ServiceAccount must never act for itself on a caller's behalf.
type impersonationRequired struct{ http.RoundTripper }

func (t impersonationRequired) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Header.Get("Impersonate-User") == "" || r.Header.Get("Impersonate-Group") == "" {
		return nil, errors.New("refusing a kube request without impersonation")
	}
	return t.RoundTripper.RoundTrip(r)
}

// WrappedRoundTripper lets client-go helpers reach the underlying transport.
func (t impersonationRequired) WrappedRoundTripper() http.RoundTripper { return t.RoundTripper }

// k8sResponder answers when the apiserver can't be reached.
type k8sResponder struct{ log *slog.Logger }

func (k *k8sResponder) Error(w http.ResponseWriter, r *http.Request, err error) {
	k.log.WarnContext(r.Context(), "kube proxy failed", slog.String("path", r.URL.Path), slog.Any("error", err))
	writeError(w, http.StatusBadGateway, codeBadGateway, "the Kubernetes API did not answer: "+err.Error())
}
