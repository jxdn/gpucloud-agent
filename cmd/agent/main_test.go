package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	"github.com/jxdn/gpucloud-api/tunnel"
	"github.com/jxdn/gpucloud-api/version"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sversion "k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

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

func noKube() (*rest.Config, kubernetes.Interface, error) {
	return nil, nil, errors.New("no kube in this test")
}

// fakeKube is a fake clientset and an apiserver config nothing listens on.
func fakeKube(cs kubernetes.Interface) func() (*rest.Config, kubernetes.Interface, error) {
	return func() (*rest.Config, kubernetes.Interface, error) {
		return &rest.Config{Host: "https://127.0.0.1:1", BearerToken: "unused"}, cs, nil
	}
}

func TestVersion(t *testing.T) {
	var out bytes.Buffer
	require.NoError(t, run(context.Background(), []string{"--version"}, nil, &out, io.Discard, deps{newKube: noKube}))
	require.True(t, strings.HasPrefix(out.String(), "agent "), out.String())
}

func TestBadArgs(t *testing.T) {
	d := deps{newKube: noKube}
	require.Error(t, run(context.Background(), []string{"--nope"}, nil, io.Discard, io.Discard, d))
	require.ErrorContains(t, run(context.Background(), []string{"serve"}, nil, io.Discard, io.Discard, d), "unexpected arguments")
	require.ErrorIs(t, run(context.Background(), []string{"-h"}, nil, io.Discard, io.Discard, d), flag.ErrHelp)
}

func TestRefusesToStartWithAllProblems(t *testing.T) {
	err := run(context.Background(), nil, func(string) string { return "" }, io.Discard, io.Discard, deps{newKube: noKube})
	for _, want := range []string{"HUB_URL", "HUB_CLUSTER_ID", "HUB_TOKEN"} {
		require.ErrorContains(t, err, want)
	}
}

func TestRefusesPlainHTTPHubURL(t *testing.T) {
	env := map[string]string{"HUB_URL": "http://hub.example.test", "HUB_CLUSTER_ID": ids.NewClusterID(), "HUB_TOKEN": ids.NewToken()}
	err := run(context.Background(), nil, func(k string) string { return env[k] }, io.Discard, io.Discard, deps{newKube: noKube})
	require.ErrorContains(t, err, "HUB_URL")
	require.ErrorContains(t, err, "https://")
}

func TestKubeClientError(t *testing.T) {
	env := map[string]string{"HUB_URL": "https://hub.example.test", "HUB_CLUSTER_ID": ids.NewClusterID(), "HUB_TOKEN": ids.NewToken()}
	err := run(context.Background(), nil, func(k string) string { return env[k] }, io.Discard, io.Discard, deps{newKube: noKube})
	require.ErrorContains(t, err, "no kube in this test")
}

func TestInClusterClientOutsideAPod(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	_, _, err := inClusterClient()
	require.ErrorContains(t, err, "inside a pod")
}

// The kube proxy needs a verifiable https apiserver; anything else stops
// the agent before it connects.
func TestRunRefusesBadKubeConfig(t *testing.T) {
	env := map[string]string{"HUB_URL": "https://hub.example.test", "HUB_CLUSTER_ID": ids.NewClusterID(), "HUB_TOKEN": ids.NewToken()}
	err := run(context.Background(), nil, func(k string) string { return env[k] }, io.Discard, io.Discard, deps{
		newKube: func() (*rest.Config, kubernetes.Interface, error) {
			return &rest.Config{Host: "http://10.96.0.1"}, fake.NewClientset(), nil
		},
	})
	require.ErrorContains(t, err, "https://")
}

// TestRunReportsAndServesHealth starts the whole agent against a TLS fake
// hub trusted only through HUB_CA_PEM, with a fake clientset: it reports,
// opens the tunnel and serves its local /healthz.
func TestRunReportsAndServesHealth(t *testing.T) {
	clusterID, token := ids.NewClusterID(), ids.NewToken()
	reports := make(chan api.AgentStatus, 10)
	sessions := make(chan *tunnel.Session, 10)
	versions := make(chan string, 10)
	polls := make(chan string, 10)
	hub := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("X-Hub-Cluster-ID") != clusterID {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == tunnel.Path {
			s, err := tunnel.Serve(w, r, tunnel.ServeOptions{})
			if err != nil {
				return
			}
			versions <- r.Header.Get(tunnel.HeaderAgentVersion)
			sessions <- s
			<-s.Done()
			return
		}
		if r.URL.Path == "/agent/v1/desired" {
			polls <- r.URL.Query().Get("revision")
			if r.URL.Query().Get("revision") != "0" {
				<-r.Context().Done() // nothing newer: hold the long-poll
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"revision":3,"namespace":"hub-workloads","objects":[`+
				`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"inf-a","namespace":"hub-workloads",`+
				`"labels":{"hub.local/managed":"true","hub.local/endpoint-id":"ep-aaaaaaaaaa"}},"spec":{"replicas":1}}]}`)
			return
		}
		if r.URL.Path != "/agent/v1/status" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var st api.AgentStatus
		if err := json.NewDecoder(r.Body).Decode(&st); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		reports <- st
		w.WriteHeader(http.StatusNoContent)
	}))
	hub.Config.ErrorLog = log.New(io.Discard, "", 0)
	hub.StartTLS()
	t.Cleanup(hub.Close)

	env := map[string]string{
		"HUB_URL":           hub.URL,
		"HUB_CLUSTER_ID":    clusterID,
		"HUB_TOKEN":         token,
		"HUB_CA_PEM":        string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: hub.Certificate().Raw})),
		"AGENT_HEALTH_ADDR": "127.0.0.1:0",
		"LOG_LEVEL":         "debug",
	}
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-1"}}
	n.Status.Allocatable = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")}
	cs := fake.NewClientset(n)
	cs.Discovery().(*fakediscovery.FakeDiscovery).FakedServerVersion = &k8sversion.Info{GitVersion: "v1.34.2"}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "apps", Version: "v1", Resource: "deployments"}: "DeploymentList",
		{Version: "v1", Resource: "services"}:                   "ServiceList",
	})
	applied := make(chan k8stesting.PatchActionImpl, 10)
	dyn.PrependReactor("patch", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		applied <- a.(k8stesting.PatchActionImpl)
		return true, nil, nil
	})

	logs := &syncBuffer{}
	addrc := make(chan string, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, nil, func(k string) string { return env[k] }, io.Discard, logs, deps{
			newKube:    fakeKube(cs),
			newDynamic: func(*rest.Config) (dynamic.Interface, error) { return dyn, nil },
			listening:  func(addr string) { addrc <- addr },
		})
	}()

	var addr string
	select {
	case addr = <-addrc:
	case err := <-done:
		t.Fatalf("agent exited early: %v\n%s", err, logs)
	case <-time.After(10 * time.Second):
		t.Fatal("agent did not start")
	}

	select {
	case st := <-reports:
		require.Equal(t, "v1.34.2", st.KubernetesVersion)
		require.Equal(t, 1, st.NodeCount)
		require.Equal(t, 2, st.GPUAllocatable)
	case <-time.After(10 * time.Second):
		t.Fatalf("no status report\n%s", logs)
	}

	// The poller fetched revision 3, applied it in hub-workloads with the
	// hub-agent field manager, polls on from 3, and the reporter says so.
	select {
	case pa := <-applied:
		require.Equal(t, "hub-workloads", pa.GetNamespace())
		require.Equal(t, "inf-a", pa.GetName())
		require.Equal(t, "hub-agent", pa.GetPatchOptions().FieldManager)
	case <-time.After(10 * time.Second):
		t.Fatalf("desired state not applied\n%s", logs)
	}
	require.Equal(t, "0", <-polls)
	require.Equal(t, "3", <-polls)
	deadline := time.After(10 * time.Second)
	for done := false; !done; {
		select {
		case st := <-reports:
			done = st.AppliedRevision == 3 && st.ApplyError == ""
		case <-deadline:
			t.Fatalf("no report of the applied revision\n%s", logs)
		}
	}

	var sess *tunnel.Session
	select {
	case sess = <-sessions:
	case <-time.After(10 * time.Second):
		t.Fatalf("no tunnel\n%s", logs)
	}
	require.Equal(t, version.Version, <-versions)
	resp, err := (&http.Client{Transport: sess.Transport()}).Get("http://agent/healthz")
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "the hub reaches the agent through the tunnel")
	require.Equal(t, "ok\n", string(body))
	resp, err = (&http.Client{Transport: sess.Transport()}).Get("http://agent/k8s/api/v1/pods")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusForbidden, resp.StatusCode, "the kube proxy is wired and wants an identity")

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err = client.Get("http://" + addr + "/healthz")
	require.NoError(t, err)
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "ok\n", string(body))

	resp, err = client.Get("http://" + addr + "/other")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("agent did not stop")
	}
	select {
	case <-sess.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("stopping the agent did not close the tunnel")
	}
	require.Contains(t, logs.String(), "agent starting")
	require.Contains(t, logs.String(), "agent stopped")
	require.NotContains(t, logs.String(), token, "the token is never logged")
}

func TestHealthListenFails(t *testing.T) {
	env := map[string]string{
		"HUB_URL": "https://hub.example.test", "HUB_CLUSTER_ID": ids.NewClusterID(), "HUB_TOKEN": ids.NewToken(),
		"AGENT_HEALTH_ADDR": "256.0.0.1:1",
	}
	err := run(context.Background(), nil, func(k string) string { return env[k] }, io.Discard, io.Discard, deps{
		newKube: fakeKube(fake.NewClientset()),
	})
	require.ErrorContains(t, err, "listen on")
}

func TestNewLogger(t *testing.T) {
	var buf bytes.Buffer
	newLogger(0, &buf, false).Info("x")
	require.True(t, strings.HasPrefix(buf.String(), "{"), "JSON when not a terminal")
	buf.Reset()
	newLogger(0, &buf, true).Info("x")
	require.True(t, strings.HasPrefix(buf.String(), "time="), "text on a terminal")
}
