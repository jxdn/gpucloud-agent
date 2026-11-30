package handler

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	"github.com/stretchr/testify/require"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/proxy"
	"k8s.io/client-go/rest"
)

// apiserver is a fake kube-apiserver over TLS. It records the requests it
// receives and serves a list, a watch that waits for release, and an exec
// endpoint that upgrades to a WebSocket echo.
type apiserver struct {
	srv     *httptest.Server
	token   string // the agent's ServiceAccount token
	release chan struct{}
	mu      sync.Mutex
	got     []*http.Request
}

func newAPIServer(t *testing.T) *apiserver {
	t.Helper()
	a := &apiserver{token: ids.NewToken(), release: make(chan struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/namespaces/default/pods/p/exec", func(w http.ResponseWriter, r *http.Request) {
		a.record(r)
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for {
			typ, msg, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if err := c.Write(r.Context(), typ, append([]byte("echo: "), msg...)); err != nil {
				return
			}
		}
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		a.record(r)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "1" {
			_, _ = io.WriteString(w, `{"type":"ADDED"}`+"\n")
			_ = http.NewResponseController(w).Flush()
			select {
			case <-a.release:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, `{"type":"DELETED"}`+"\n")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"kind": "PodList", "path": r.URL.EscapedPath()})
	})
	a.srv = httptest.NewUnstartedServer(mux)
	a.srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	a.srv.StartTLS()
	t.Cleanup(a.srv.Close)
	return a
}

func (a *apiserver) record(r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.got = append(a.got, r.Clone(context.Background()))
}

func (a *apiserver) last(t *testing.T) *http.Request {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	require.NotEmpty(t, a.got, "nothing reached the apiserver")
	return a.got[len(a.got)-1]
}

func (a *apiserver) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.got)
}

// config is what rest.InClusterConfig would return: the apiserver URL, the
// cluster CA and the ServiceAccount token.
func (a *apiserver) config() *rest.Config {
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.srv.Certificate().Raw})
	return &rest.Config{Host: a.srv.URL, BearerToken: a.token, TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
}

// requireImpersonated checks that r reached the apiserver as the agent,
// impersonating exactly user and group, with nothing the client chose.
func (a *apiserver) requireImpersonated(t *testing.T, r *http.Request, user, group string) {
	t.Helper()
	require.Equal(t, []string{"Bearer " + a.token}, r.Header.Values("Authorization"), "the agent's token")
	require.Equal(t, []string{user}, r.Header.Values("Impersonate-User"))
	require.Equal(t, []string{group}, r.Header.Values("Impersonate-Group"))
	for k := range r.Header {
		switch {
		case strings.HasPrefix(k, "Impersonate-") && k != "Impersonate-User" && k != "Impersonate-Group":
			t.Errorf("client header %s reached the apiserver", k)
		case strings.HasPrefix(k, "X-Hub-Identity-"), k == "Cookie", k == "Proxy-Authorization":
			t.Errorf("header %s reached the apiserver", k)
		}
	}
}

func newK8sAgent(t *testing.T, a *apiserver) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(mustNew(t, Options{Namespace: ns, Kube: a.config()}))
	t.Cleanup(srv.Close)
	return srv
}

func identityHeaders(user, group string) []string {
	return []string{api.HeaderIdentityUser, user, api.HeaderIdentityGroup, group}
}

func get(t *testing.T, client *http.Client, u string, hdr ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Add(hdr[i], hdr[i+1])
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// AUTH-06: a valid identity reaches the apiserver as Impersonate-* with the
// agent's ServiceAccount token, the path and query kept, and every
// client-supplied credential or impersonation header removed.
func TestK8sImpersonates(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)

	resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/namespaces/a%2Fb/pods?labelSelector=app%3Dx&limit=5",
		append(identityHeaders("hub:local:alice", "hub:operators"),
			"Authorization", "Bearer client-token",
			"Proxy-Authorization", "Basic eDp5",
			"Cookie", "hub_session=x",
			"Impersonate-User", "system:admin",
			"Impersonate-Group", "system:masters",
			"Impersonate-Uid", "0",
			"Impersonate-Extra-Scopes", "all",
			"X-Hub-Identity-Other", "x",
			"Accept", "application/json")...)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var body map[string]string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "/api/v1/namespaces/a%2Fb/pods", body["path"])

	got := a.last(t)
	require.Equal(t, "/api/v1/namespaces/a%2Fb/pods", got.URL.EscapedPath())
	require.Equal(t, "labelSelector=app%3Dx&limit=5", got.URL.RawQuery)
	require.Equal(t, "application/json", got.Header.Get("Accept"))
	a.requireImpersonated(t, got, "hub:local:alice", "hub:operators")
}

// AUTH-06: missing, repeated or invalid identity headers are 403, and
// nothing reaches the apiserver.
func TestK8sRejectsIdentity(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)
	long := "hub:local:" + strings.Repeat("a", 257)

	for name, hdr := range map[string][]string{
		"no identity":      nil,
		"user only":        {api.HeaderIdentityUser, "hub:local:alice"},
		"group only":       {api.HeaderIdentityGroup, "hub:admins"},
		"two users":        {api.HeaderIdentityUser, "hub:local:alice", api.HeaderIdentityUser, "hub:local:bob", api.HeaderIdentityGroup, "hub:viewers"},
		"two groups":       {api.HeaderIdentityUser, "hub:local:alice", api.HeaderIdentityGroup, "hub:viewers", api.HeaderIdentityGroup, "hub:admins"},
		"empty user":       identityHeaders("", "hub:viewers"),
		"no hub prefix":    identityHeaders("alice", "hub:viewers"),
		"system user":      identityHeaders("system:admin", "hub:admins"),
		"no username":      identityHeaders("hub:local:", "hub:viewers"),
		"no provider":      identityHeaders("hub::alice", "hub:viewers"),
		"upper provider":   identityHeaders("hub:Local:alice", "hub:viewers"),
		"comma in user":    identityHeaders("hub:local:a,b", "hub:viewers"),
		"space in user":    identityHeaders("hub:local:a b", "hub:viewers"),
		"tab in user":      identityHeaders("hub:local:a\tb", "hub:viewers"),
		"user too long":    identityHeaders(long, "hub:viewers"),
		"system:masters":   identityHeaders("hub:local:alice", "system:masters"),
		"two in one value": identityHeaders("hub:local:alice", "hub:viewers,system:masters"),
		"group case":       identityHeaders("hub:local:alice", "hub:Admins"),
		"users case":       identityHeaders("hub:local:alice", "hub:Users"),
		"singular user":    identityHeaders("hub:local:alice", "hub:user"),
		"users and more":   identityHeaders("hub:local:alice", "hub:users,hub:admins"),
		"empty group":      identityHeaders("hub:local:alice", ""),
		"authenticated":    identityHeaders("hub:local:alice", "system:authenticated"),
		"impersonate only": {"Impersonate-User", "hub:local:alice", "Impersonate-Group", "hub:admins"},
	} {
		resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/pods", hdr...)
		require.Equal(t, http.StatusForbidden, resp.StatusCode, name)
		var e api.APIError
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&e), name)
		require.Equal(t, "forbidden", e.Code, name)
	}
	require.Zero(t, a.count(), "nothing reached the apiserver")

	// The longest valid user name passes.
	resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/pods", identityHeaders("hub:local:"+strings.Repeat("a", 256), "hub:viewers")...)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// Spec 13 §1.1: the agent accepts exactly api.AgentKubeGroups, which adds
// hub:users (the user role, sent on pod endpoints only) to the three
// kubectl groups.
func TestK8sAcceptsAgentKubeGroups(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)
	require.Len(t, api.AgentKubeGroups(), 4)
	require.Contains(t, api.AgentKubeGroups(), api.KubeGroupUsers)
	for _, g := range api.AgentKubeGroups() {
		resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/namespaces/hub-u-abcdefghij/pods/pod-abcdefghij-0/log",
			identityHeaders("hub:local:alice", g)...)
		require.Equal(t, http.StatusOK, resp.StatusCode, g)
		a.requireImpersonated(t, a.last(t), "hub:local:alice", g)
	}
}

// A Connection header naming the impersonation headers must not make the
// reverse proxy drop them and run the request as the agent itself.
func TestK8sConnectionCannotDropImpersonation(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)
	resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/pods",
		append(identityHeaders("hub:local:alice", "hub:viewers"),
			"Connection", "Impersonate-User, Impersonate-Group, Authorization")...)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	a.requireImpersonated(t, a.last(t), "hub:local:alice", "hub:viewers")
}

// The last line of defence: the transport refuses a request without
// impersonation, whatever happened before it.
func TestImpersonationRequired(t *testing.T) {
	called := false
	rt := impersonationRequired{roundTripFunc(func(*http.Request) (*http.Response, error) {
		called = true
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	for _, hdr := range []http.Header{
		{},
		{"Impersonate-User": {"hub:local:a"}},
		{"Impersonate-Group": {"hub:viewers"}},
	} {
		req := httptest.NewRequest(http.MethodGet, "https://apiserver/api", nil)
		req.Header = hdr
		_, err := rt.RoundTrip(req) //nolint:bodyclose // no response on error
		require.ErrorContains(t, err, "without impersonation")
	}
	require.False(t, called)
	req := httptest.NewRequest(http.MethodGet, "https://apiserver/api", nil)
	req.Header.Set("Impersonate-User", "hub:local:a")
	req.Header.Set("Impersonate-Group", "hub:viewers")
	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.True(t, called)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// readWatch reads watch lines in the background.
func readWatch(resp *http.Response) <-chan string {
	lines := make(chan string)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	return lines
}

// requireStreams checks that the first watch event arrives while the
// apiserver still holds the response open, then releases it.
func requireStreams(t *testing.T, a *apiserver, resp *http.Response) {
	t.Helper()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	lines := readWatch(resp)
	select {
	case l := <-lines:
		require.Equal(t, `{"type":"ADDED"}`, l)
	case <-time.After(3 * time.Second):
		t.Fatal("the first watch event was buffered")
	}
	close(a.release)
	require.Equal(t, `{"type":"DELETED"}`, <-lines)
}

// Spec 09 §14: a watch streams through the agent.
func TestK8sWatchStreams(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)
	resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/pods?watch=1", identityHeaders("hub:local:alice", "hub:viewers")...)
	requireStreams(t, a, resp)
	a.requireImpersonated(t, a.last(t), "hub:local:alice", "hub:viewers")
}

// echoExec opens the fake exec WebSocket at u with hdr and checks the echo.
func echoExec(t *testing.T, client *http.Client, u string, hdr http.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, u, &websocket.DialOptions{HTTPClient: client, HTTPHeader: hdr})
	require.NoError(t, err)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	defer func() { _ = c.CloseNow() }()
	require.NoError(t, c.Write(ctx, websocket.MessageBinary, []byte("ls\n")))
	_, got, err := c.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "echo: ls\n", string(got))
	_ = c.Close(websocket.StatusNormalClosure, "")
}

// exec, attach and port-forward upgrade: the agent dials the apiserver with
// the cluster CA and the upgrade request carries the impersonation and the
// agent's token, not the client's.
func TestK8sUpgrade(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)
	hdr := http.Header{}
	hdr.Set(api.HeaderIdentityUser, "hub:local:alice")
	hdr.Set(api.HeaderIdentityGroup, "hub:admins")
	hdr.Set("Authorization", "Bearer client-token")
	hdr.Set("Impersonate-Group", "system:masters")
	echoExec(t, http.DefaultClient, "ws"+strings.TrimPrefix(agent.URL, "http")+
		"/k8s/api/v1/namespaces/default/pods/p/exec?command=sh&stdin=true&tty=true", hdr)

	got := a.last(t)
	require.Equal(t, "/api/v1/namespaces/default/pods/p/exec", got.URL.Path)
	require.Equal(t, "command=sh&stdin=true&tty=true", got.URL.RawQuery)
	a.requireImpersonated(t, got, "hub:local:alice", "hub:admins")
}

// An apiserver that can't be reached is a 502 in the agent's error format.
func TestK8sApiserverDown(t *testing.T) {
	a := newAPIServer(t)
	agent := newK8sAgent(t, a)
	a.srv.Close()
	resp := get(t, http.DefaultClient, agent.URL+"/k8s/api/v1/pods", identityHeaders("hub:local:alice", "hub:viewers")...)
	require.Equal(t, http.StatusBadGateway, resp.StatusCode)
	var e api.APIError
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&e))
	require.Equal(t, codeBadGateway, e.Code)
	require.NotContains(t, e.Error, a.token)
}

// otherCA is a freshly generated CA certificate, unrelated to the one
// httptest servers use.
func otherCA(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "other test CA"},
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

// The apiserver's certificate is verified: a different CA fails for plain
// requests and for upgrades.
func TestK8sVerifiesApiserverCertificate(t *testing.T) {
	a := newAPIServer(t)
	cfg := a.config()
	cfg.CAData = otherCA(t)
	srv := httptest.NewServer(mustNew(t, Options{Namespace: ns, Kube: cfg}))
	t.Cleanup(srv.Close)

	resp := get(t, http.DefaultClient, srv.URL+"/k8s/api/v1/pods", identityHeaders("hub:local:alice", "hub:viewers")...)
	require.Equal(t, http.StatusBadGateway, resp.StatusCode)
	_, _, err := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http")+"/k8s/api/v1/namespaces/default/pods/p/exec",
		&websocket.DialOptions{HTTPHeader: http.Header{api.HeaderIdentityUser: {"hub:local:alice"}, api.HeaderIdentityGroup: {"hub:admins"}}})
	require.Error(t, err)
	require.Zero(t, a.count())
}

// HTTPS_PROXY is for the hub: neither apiserver transport uses it.
func TestK8sIgnoresHTTPSProxy(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://proxy.example.test:3128")
	t.Setenv("HTTP_PROXY", "http://proxy.example.test:3128")
	t.Setenv("NO_PROXY", "")
	p, err := newK8sProxy(&rest.Config{Host: "https://10.96.0.1", BearerToken: "x"}, discard())
	require.NoError(t, err)
	up := p.upstream.(*proxy.UpgradeAwareHandler)
	req := httptest.NewRequest(http.MethodGet, "https://10.96.0.1/api", nil)

	for name, rt := range map[string]http.RoundTripper{"plain": up.Transport, "upgrade": up.UpgradeTransport} {
		tr := innerTransport(t, rt)
		require.NotNil(t, tr.Proxy, name)
		u, err := tr.Proxy(req)
		require.NoError(t, err, name)
		require.Nil(t, u, "%s transport uses a proxy", name)
		require.NotNil(t, tr.TLSClientConfig, name)
		require.False(t, tr.TLSClientConfig.InsecureSkipVerify, name)
	}
}

// innerTransport unwraps client-go round trippers down to the http.Transport.
func innerTransport(t *testing.T, rt http.RoundTripper) *http.Transport {
	t.Helper()
	for range 20 {
		switch v := rt.(type) {
		case *http.Transport:
			return v
		case utilnet.RoundTripperWrapper:
			rt = v.WrappedRoundTripper()
		default:
			t.Fatalf("cannot unwrap %T", rt)
		}
	}
	t.Fatal("transport chain too deep")
	return nil
}

func TestNewK8sProxyRefusesBadConfigs(t *testing.T) {
	for name, cfg := range map[string]*rest.Config{
		"nil":        nil,
		"plain http": {Host: "http://10.96.0.1"},
		"no scheme":  {Host: "10.96.0.1:443"},
		"no host":    {Host: "https://"},
		"insecure":   {Host: "https://10.96.0.1", TLSClientConfig: rest.TLSClientConfig{Insecure: true}},
		"bad CA":     {Host: "https://10.96.0.1", TLSClientConfig: rest.TLSClientConfig{CAData: []byte("not a cert")}},
	} {
		_, err := newK8sProxy(cfg, discard())
		require.Error(t, err, name)
		_, err = New(Options{Namespace: ns, Kube: cfg})
		require.Error(t, err, name)
	}
}

func TestIdentity(t *testing.T) {
	user, group, ok := identity(http.Header{api.HeaderIdentityUser: {"hub:corp-ad:jane.doe@example.test"}, api.HeaderIdentityGroup: {"hub:viewers"}})
	require.True(t, ok)
	require.Equal(t, "hub:corp-ad:jane.doe@example.test", user)
	require.Equal(t, "hub:viewers", group)
	for _, g := range []string{"hub:admins", "hub:operators", "hub:viewers"} {
		_, _, ok := identity(http.Header{api.HeaderIdentityUser: {"hub:local:a"}, api.HeaderIdentityGroup: {g}})
		require.True(t, ok, g)
	}
}

func TestAPIPath(t *testing.T) {
	require.Equal(t, "/api/v1/pods", apiPath("/k8s/api/v1/pods"))
	require.Equal(t, "/", apiPath("/k8s/"))
	require.Equal(t, "/", apiPath("/k8s"))
}

func TestIsUpgrade(t *testing.T) {
	require.True(t, isUpgrade(http.Header{"Connection": {"Upgrade"}}))
	require.True(t, isUpgrade(http.Header{"Connection": {"keep-alive, upgrade"}}))
	require.True(t, isUpgrade(http.Header{"Connection": {"close", "Upgrade"}}))
	require.False(t, isUpgrade(http.Header{"Connection": {"keep-alive"}}))
	require.False(t, isUpgrade(http.Header{"Upgrade": {"websocket"}}))
	require.False(t, isUpgrade(http.Header{}))
}

// The full path of AUTH-06 and T08: a hub-like reverse proxy sends
// /k8s/{clusterId}/... through the real tunnel to the agent, which
// impersonates on a fake apiserver. Lists, watches and exec upgrades work;
// a request the hub sends without a valid identity is refused.
func TestK8sThroughTunnel(t *testing.T) {
	a := newAPIServer(t)
	client := throughTunnel(t, mustNew(t, Options{Namespace: ns, Kube: a.config()}))

	// What gpucloud-hub's rewriteK8s does, reduced to the parts the agent sees.
	const user, group = "hub:local:alice", "hub:operators"
	hub := httptest.NewServer(&httputil.ReverseProxy{
		Transport:     client.Transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme, pr.Out.URL.Host = "http", "agent"
			pr.Out.URL.Path = "/k8s" + strings.TrimPrefix(pr.In.URL.Path, "/k8s/c-1")
			pr.Out.URL.RawPath = ""
			pr.Out.Header.Del("Authorization")
			pr.Out.Header.Del("X-Test-Group")
			switch g := pr.In.Header.Get("X-Test-Group"); g {
			case "none":
			case "":
				pr.Out.Header.Set(api.HeaderIdentityUser, user)
				pr.Out.Header.Set(api.HeaderIdentityGroup, group)
			default:
				pr.Out.Header.Set(api.HeaderIdentityUser, user)
				pr.Out.Header.Set(api.HeaderIdentityGroup, g)
			}
		},
	})
	t.Cleanup(hub.Close)

	resp := get(t, http.DefaultClient, hub.URL+"/k8s/c-1/api/v1/pods?limit=1", "Authorization", "Bearer hub-api-token")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	a.requireImpersonated(t, a.last(t), user, group)
	require.Equal(t, "limit=1", a.last(t).URL.RawQuery)

	n := a.count()
	resp = get(t, http.DefaultClient, hub.URL+"/k8s/c-1/api/v1/pods", "X-Test-Group", "none")
	require.Equal(t, http.StatusForbidden, resp.StatusCode, "the agent refuses a request without identity")
	resp = get(t, http.DefaultClient, hub.URL+"/k8s/c-1/api/v1/pods", "X-Test-Group", "system:masters")
	require.Equal(t, http.StatusForbidden, resp.StatusCode, "the agent refuses a forbidden group")
	require.Equal(t, n, a.count())

	resp = get(t, http.DefaultClient, hub.URL+"/k8s/c-1/api/v1/pods?watch=1")
	requireStreams(t, a, resp)

	echoExec(t, http.DefaultClient, "ws"+strings.TrimPrefix(hub.URL, "http")+"/k8s/c-1/api/v1/namespaces/default/pods/p/exec?command=sh", nil)
	got := a.last(t)
	require.Equal(t, "/api/v1/namespaces/default/pods/p/exec", got.URL.Path)
	a.requireImpersonated(t, got, user, group)
}

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }
