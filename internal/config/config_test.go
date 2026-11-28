package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/ids"
	"github.com/stretchr/testify/require"
)

// validEnv returns a complete, valid environment with generated values.
func validEnv() map[string]string {
	return map[string]string{
		"HUB_URL":        "https://hub.example.test",
		"HUB_CLUSTER_ID": ids.NewClusterID(),
		"HUB_TOKEN":      ids.NewToken(),
	}
}

func load(env map[string]string) (Config, error) {
	return Load(func(k string) string { return env[k] })
}

// testCAPEM returns a freshly generated self-signed CA certificate as PEM.
func testCAPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "gpucloud test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestLoadDefaults(t *testing.T) {
	env := validEnv()
	c, err := load(env)
	require.NoError(t, err)
	require.Equal(t, "https://hub.example.test", c.HubURL)
	require.Equal(t, env["HUB_CLUSTER_ID"], c.ClusterID)
	require.Equal(t, env["HUB_TOKEN"], c.Token.Reveal())
	require.Equal(t, DefaultWorkloadsNamespace, c.WorkloadsNamespace)
	require.Equal(t, DefaultHealthAddr, c.HealthAddr)
	require.Equal(t, slog.LevelInfo, c.LogLevel)
	require.False(t, c.AllowInsecureHTTP)
	require.Nil(t, c.CAPEM)
}

func TestLoadAllSet(t *testing.T) {
	env := validEnv()
	env["HUB_URL"] = "https://gateway:8443/"
	env["HUB_WORKLOADS_NAMESPACE"] = "other-ns"
	env["AGENT_HEALTH_ADDR"] = "127.0.0.1:0"
	env["LOG_LEVEL"] = "DEBUG"
	env["HUB_CA_PEM"] = string(testCAPEM(t))
	c, err := load(env)
	require.NoError(t, err)
	require.Equal(t, "https://gateway:8443", c.HubURL)
	require.Equal(t, "other-ns", c.WorkloadsNamespace)
	require.Equal(t, "127.0.0.1:0", c.HealthAddr)
	require.Equal(t, slog.LevelDebug, c.LogLevel)
	require.NotEmpty(t, c.CAPEM)
}

func TestLoadListsEveryProblem(t *testing.T) {
	_, err := load(map[string]string{
		"HUB_WORKLOADS_NAMESPACE":   "Not_A_Namespace",
		"AGENT_HEALTH_ADDR":         "8081",
		"LOG_LEVEL":                 "loud",
		"AGENT_ALLOW_INSECURE_HTTP": "maybe",
		"HUB_CA_PEM":                "not pem",
	})
	var cerr *Error
	require.ErrorAs(t, err, &cerr)
	msg := err.Error()
	for _, want := range []string{
		"HUB_URL: required", "HUB_CLUSTER_ID: required", "HUB_TOKEN: required",
		"HUB_WORKLOADS_NAMESPACE", "AGENT_HEALTH_ADDR", "LOG_LEVEL", "AGENT_ALLOW_INSECURE_HTTP", "HUB_CA_PEM",
	} {
		require.Contains(t, msg, want)
	}
	require.Len(t, cerr.Problems, 8)
}

func TestLoadRejects(t *testing.T) {
	tests := []struct {
		name, key, value, want string
	}{
		{"plain http", "HUB_URL", "http://hub.example.test", "must use https://"},
		{"ws scheme", "HUB_URL", "wss://hub.example.test", "must use https://"},
		{"relative", "HUB_URL", "hub.example.test", "absolute URL"},
		{"path", "HUB_URL", "https://hub.example.test/x", "no credentials, path"},
		{"query", "HUB_URL", "https://hub.example.test?a=b", "no credentials, path"},
		{"credentials", "HUB_URL", "https://u:p@hub.example.test", "no credentials, path"},
		{"cluster id shape", "HUB_CLUSTER_ID", "cluster-1", "not a cluster ID"},
		{"token shape", "HUB_TOKEN", "short", "64 lowercase hex"},
		{"health port", "AGENT_HEALTH_ADDR", ":99999", "between 0 and 65535"},
		{"ca private key", "HUB_CA_PEM", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n", "only CA certificates"},
		{"ca bad cert", "HUB_CA_PEM", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n", "certificate 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := validEnv()
			env[tt.key] = tt.value
			_, err := load(env)
			require.ErrorContains(t, err, tt.key)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestTokenNeverInErrors(t *testing.T) {
	env := validEnv()
	env["HUB_TOKEN"] = strings.ToUpper(ids.NewToken()) // wrong shape, secret-looking
	_, err := load(env)
	require.Error(t, err)
	require.NotContains(t, err.Error(), env["HUB_TOKEN"])
}

func TestPlainHTTPNeedsOptIn(t *testing.T) {
	env := validEnv()
	env["HUB_URL"] = "http://127.0.0.1:8080"
	_, err := load(env)
	require.ErrorContains(t, err, "AGENT_ALLOW_INSECURE_HTTP=true is for tests only")

	env["AGENT_ALLOW_INSECURE_HTTP"] = "true"
	c, err := load(env)
	require.NoError(t, err)
	require.Equal(t, "http://127.0.0.1:8080", c.HubURL)
}

func TestSecretIsRedacted(t *testing.T) {
	s := Secret("0123456789abcdef")
	for _, out := range []string{fmt.Sprint(s), fmt.Sprintf("%v %s %q %x %#v", s, s, s, s, s)} {
		require.NotContains(t, out, "0123456789abcdef")
	}
	b, err := s.MarshalText()
	require.NoError(t, err)
	require.Equal(t, "[redacted]", string(b))
	require.Equal(t, "[redacted]", s.LogValue().String())
	require.Equal(t, "", Secret("").String())
}

func TestRootCAs(t *testing.T) {
	pool, err := RootCAs(nil)
	require.NoError(t, err)
	require.NotNil(t, pool)

	_, err = RootCAs([]byte("garbage"))
	require.ErrorContains(t, err, "no PEM certificate")

	ca := testCAPEM(t)
	_, err = RootCAs(append(append([]byte{}, ca...), "trailing junk"...))
	require.ErrorContains(t, err, "not a PEM certificate")

	two := append(append([]byte{}, ca...), testCAPEM(t)...)
	_, err = RootCAs(two)
	require.NoError(t, err)
}

// The transport trusts HUB_CA_PEM, verifies certificates, and refuses TLS < 1.2.
func TestHubTransportTrustsCA(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})

	env := validEnv()
	env["HUB_URL"] = srv.URL
	env["HUB_CA_PEM"] = string(caPEM)
	c, err := load(env)
	require.NoError(t, err)
	tlsCfg := c.TLSConfig()
	require.Equal(t, uint16(tls.VersionTLS12), tlsCfg.MinVersion)
	require.False(t, tlsCfg.InsecureSkipVerify)

	tr := c.HubTransport()
	require.NotNil(t, tr.Proxy)
	resp, err := (&http.Client{Transport: tr}).Get(srv.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// Without the CA, verification fails.
	env["HUB_CA_PEM"] = ""
	c, err = load(env)
	require.NoError(t, err)
	_, err = (&http.Client{Transport: c.HubTransport()}).Get(srv.URL)
	var unknown x509.UnknownAuthorityError
	require.True(t, errors.As(err, &unknown), "want an unknown-authority error, got %v", err)
}
