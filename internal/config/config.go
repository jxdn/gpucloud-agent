// Package config reads the agent's settings from environment variables
// (spec 09 §9.8, spec 11 §2.5) and refuses to start on any invalid value,
// listing every problem at once.
package config

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/jxdn/gpucloud-api/ids"
)

// Defaults (spec 09 §9.8).
const (
	DefaultWorkloadsNamespace = "hub-workloads"
	DefaultHealthAddr         = ":8081"
)

// Config is the agent's configuration. Build it with Load.
type Config struct {
	HubURL    string // HUB_URL: scheme://host[:port] of the hub's gateway, without a trailing slash
	ClusterID string // HUB_CLUSTER_ID
	Token     Secret // HUB_TOKEN: the cluster's agent token; never log it

	// CAPEM is HUB_CA_PEM: extra CA certificates trusted for HUB_URL, added
	// to the system pool. Empty when the hub's certificate is publicly trusted.
	CAPEM []byte

	AllowInsecureHTTP bool // AGENT_ALLOW_INSECURE_HTTP: allow an http:// HUB_URL (Go tests only)

	WorkloadsNamespace string     // HUB_WORKLOADS_NAMESPACE
	HealthAddr         string     // AGENT_HEALTH_ADDR: local liveness listener
	LogLevel           slog.Level // LOG_LEVEL: debug, info, warn, error

	rootCAs *x509.CertPool // system pool plus CAPEM, built by Load
}

// Secret is a configuration value that must never be printed or logged. fmt
// and slog show "[redacted]" (or "" when unset); Reveal returns the value.
type Secret string

// Reveal returns the secret value.
func (s Secret) Reveal() string { return string(s) }

// String implements fmt.Stringer (%v, %s, %q, %x) without the value.
func (s Secret) String() string {
	if s == "" {
		return ""
	}
	return "[redacted]"
}

// GoString implements fmt.GoStringer (%#v) without the value.
func (s Secret) GoString() string { return `config.Secret("` + s.String() + `")` }

// LogValue implements slog.LogValuer without the value.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.String()) }

// MarshalText keeps the value out of JSON and other text encodings.
func (s Secret) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Error lists every problem found, one per line.
type Error struct {
	Problems []string
}

func (e *Error) Error() string {
	return "invalid configuration:\n  " + strings.Join(e.Problems, "\n  ")
}

// dnsLabelRe is a Kubernetes namespace name (RFC 1123 label).
var dnsLabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// Load reads the configuration. getenv is os.Getenv in production.
func Load(getenv func(string) string) (Config, error) {
	l := loader{getenv: getenv}

	c := Config{
		AllowInsecureHTTP:  l.boolean("AGENT_ALLOW_INSECURE_HTTP"),
		WorkloadsNamespace: l.str("HUB_WORKLOADS_NAMESPACE", DefaultWorkloadsNamespace),
		HealthAddr:         l.str("AGENT_HEALTH_ADDR", DefaultHealthAddr),
		LogLevel:           l.logLevel("LOG_LEVEL"),
	}

	if raw := l.str("HUB_URL", ""); raw == "" {
		l.fail("HUB_URL: required (the hub's https:// URL, from the install Secret)")
	} else if u, err := CheckHubURL(raw, c.AllowInsecureHTTP); err != nil {
		l.fail("HUB_URL: %v", err)
	} else {
		c.HubURL = u
	}

	switch c.ClusterID = l.str("HUB_CLUSTER_ID", ""); {
	case c.ClusterID == "":
		l.fail("HUB_CLUSTER_ID: required (from the install Secret)")
	case !ids.IsClusterID(c.ClusterID):
		l.fail("HUB_CLUSTER_ID: %q is not a cluster ID (c- and 10 characters a-z, 2-7)", c.ClusterID)
	}

	// The token's value never appears in a message.
	switch tok := strings.TrimSpace(getenv("HUB_TOKEN")); {
	case tok == "":
		l.fail("HUB_TOKEN: required (from the install Secret)")
	case !ids.IsToken(tok):
		l.fail("HUB_TOKEN: must be 64 lowercase hex characters; re-install the agent from the portal")
	default:
		c.Token = Secret(tok)
	}

	if !dnsLabelRe.MatchString(c.WorkloadsNamespace) {
		l.fail("HUB_WORKLOADS_NAMESPACE: %q is not a valid namespace name", c.WorkloadsNamespace)
	}
	if _, port, err := net.SplitHostPort(c.HealthAddr); err != nil {
		l.fail("AGENT_HEALTH_ADDR: %q must be host:port, e.g. :8081", c.HealthAddr)
	} else if n, err := strconv.Atoi(port); err != nil || n < 0 || n > 65535 {
		l.fail("AGENT_HEALTH_ADDR: port %q must be between 0 and 65535", port)
	}

	c.CAPEM = []byte(strings.TrimSpace(getenv("HUB_CA_PEM")))
	if len(c.CAPEM) == 0 {
		c.CAPEM = nil
	}
	pool, err := RootCAs(c.CAPEM)
	if err != nil {
		l.fail("HUB_CA_PEM: %v", err)
	}
	c.rootCAs = pool

	if len(l.problems) > 0 {
		return Config{}, &Error{Problems: l.problems}
	}
	return c, nil
}

// CheckHubURL validates a hub URL and returns it as scheme://host[:port].
// It must be https (spec 11 §2.5); http is accepted only when allowInsecure
// is true, which only Go tests set.
func CheckHubURL(raw string, allowInsecure bool) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Hostname() == "" {
		return "", fmt.Errorf("%q must be an absolute URL such as https://hub.example.com", raw)
	}
	switch {
	case u.Scheme == "https":
	case u.Scheme == "http" && allowInsecure:
	case u.Scheme == "http":
		return "", fmt.Errorf("%q must use https:// (HTTPS is required in every environment; AGENT_ALLOW_INSECURE_HTTP=true is for tests only)", raw)
	default:
		return "", fmt.Errorf("%q must use https://", raw)
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("%q must be just scheme://host[:port], with no credentials, path, query or fragment", raw)
	}
	return u.Scheme + "://" + u.Host, nil
}

// RootCAs returns the system certificate pool with the certificates in
// caPEM added. caPEM may be empty; if it is not, it must hold only
// CERTIFICATE blocks, at least one, all parseable.
func RootCAs(caPEM []byte) (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool() // no system pool (e.g. a scratch image): trust only HUB_CA_PEM
	}
	rest, n := caPEM, 0
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("contains a %q block; it must hold only CA certificates", block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("certificate %d: %w", n+1, err)
		}
		pool.AddCert(cert)
		n++
	}
	if len(caPEM) > 0 && n == 0 {
		return nil, errors.New("no PEM certificate found")
	}
	if len(strings.TrimSpace(string(rest))) > 0 {
		return nil, errors.New("has data that is not a PEM certificate")
	}
	return pool, nil
}

// TLSConfig is the client TLS configuration for every connection to the hub:
// the system pool plus HUB_CA_PEM, TLS 1.2 or newer, always verified.
func (c Config) TLSConfig() *tls.Config {
	return &tls.Config{RootCAs: c.rootCAs, MinVersion: tls.VersionTLS12}
}

// HubTransport is the HTTP transport for requests to the hub. It honours
// HTTPS_PROXY / NO_PROXY (spec 09 §9.8) and uses TLSConfig.
func (c Config) HubTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = http.ProxyFromEnvironment
	t.TLSClientConfig = c.TLSConfig()
	return t
}

type loader struct {
	getenv   func(string) string
	problems []string
}

func (l *loader) fail(format string, args ...any) {
	l.problems = append(l.problems, fmt.Sprintf(format, args...))
}

// str returns the trimmed value, or def when unset or blank.
func (l *loader) str(key, def string) string {
	if v := strings.TrimSpace(l.getenv(key)); v != "" {
		return v
	}
	return def
}

func (l *loader) boolean(key string) bool {
	v := l.str(key, "")
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail("%s: %q is not a boolean (use true or false)", key, v)
	}
	return b
}

func (l *loader) logLevel(key string) slog.Level {
	v := l.str(key, "info")
	var lvl slog.Level
	switch strings.ToLower(v) {
	case "debug", "info", "warn", "error":
		_ = lvl.UnmarshalText([]byte(v))
	default:
		l.fail("%s: %q must be debug, info, warn or error", key, v)
	}
	return lvl
}
