package handler

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// dnsLabelRe is a Kubernetes Service name (RFC 1035 label).
var dnsLabelRe = regexp.MustCompile(`^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$`)

const svcPrefix = "/svc/"

func clusterDNSTarget(namespace, service string, port int) string {
	return net.JoinHostPort(service+"."+namespace+".svc", strconv.Itoa(port))
}

// svcProxy serves /svc/{namespace}/{service}/{port}/{rest} (spec 09 §9.7):
// it reaches only HUB_WORKLOADS_NAMESPACE, checks the service name and port,
// and proxies to http://{service}.{namespace}.svc:{port}/{rest} with the
// query kept. It streams (FlushInterval -1) and passes upgrades through.
type svcProxy struct {
	namespace string
	target    func(namespace, service string, port int) string
	log       *slog.Logger
	transport http.RoundTripper
}

func (p *svcProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Split the escaped path, so an encoded "/" can't move a segment.
	parts := strings.SplitN(strings.TrimPrefix(r.URL.EscapedPath(), svcPrefix), "/", 4)
	if len(parts) < 3 {
		writeError(w, http.StatusNotFound, "not_found", "use /svc/{namespace}/{service}/{port}/{path}")
		return
	}
	ns, nsErr := url.PathUnescape(parts[0])
	svc, svcErr := url.PathUnescape(parts[1])
	portStr, portErr := url.PathUnescape(parts[2])
	if nsErr != nil || ns != p.namespace {
		writeError(w, http.StatusForbidden, "forbidden", "only services in namespace "+p.namespace+" can be reached")
		return
	}
	if svcErr != nil || !dnsLabelRe.MatchString(svc) {
		writeError(w, http.StatusBadRequest, codeBadRequest, "service must be a DNS label")
		return
	}
	port, err := strconv.Atoi(portStr)
	if portErr != nil || err != nil || port < 1 || port > 65535 || strconv.Itoa(port) != portStr {
		writeError(w, http.StatusBadRequest, codeBadRequest, "port must be a number from 1 to 65535")
		return
	}
	rest := "/"
	if len(parts) == 4 {
		rest += parts[3]
	}
	restPath, _ := url.PathUnescape(rest) // EscapedPath is always validly escaped
	target := p.target(ns, svc, port)

	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = target
			pr.Out.URL.Path = restPath
			pr.Out.URL.RawPath = rest
			pr.Out.Host = "" // use the target's host
			for k := range pr.Out.Header {
				if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Hub-Identity-") {
					pr.Out.Header.Del(k) // meant for /k8s/ only
				}
			}
		},
		Transport:     p.transport,
		FlushInterval: -1, // SSE token streams must not be buffered (spec 09 §14)
		ErrorLog:      slog.NewLogLogger(p.log.Handler(), slog.LevelWarn),
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			p.log.Warn("service proxy failed", slog.String("service", svc), slog.Int("port", port), slog.Any("error", err))
			writeError(w, http.StatusBadGateway, codeBadGateway, fmt.Sprintf("service %s port %d is not reachable", svc, port))
		},
	}
	proxy.ServeHTTP(w, r)
}
