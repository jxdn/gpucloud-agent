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
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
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

func noKube() (kubernetes.Interface, error) { return nil, errors.New("no kube in this test") }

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
	_, err := inClusterClient()
	require.ErrorContains(t, err, "inside a pod")
}

// TestRunReportsAndServesHealth starts the whole agent against a TLS fake
// hub trusted only through HUB_CA_PEM, with a fake clientset.
func TestRunReportsAndServesHealth(t *testing.T) {
	clusterID, token := ids.NewClusterID(), ids.NewToken()
	reports := make(chan api.AgentStatus, 10)
	hub := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/agent/v1/status" || r.Header.Get("Authorization") != "Bearer "+token ||
			r.Header.Get("X-Hub-Cluster-ID") != clusterID {
			w.WriteHeader(http.StatusUnauthorized)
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
	cs.Discovery().(*fakediscovery.FakeDiscovery).FakedServerVersion = &version.Info{GitVersion: "v1.34.2"}

	logs := &syncBuffer{}
	addrc := make(chan string, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, nil, func(k string) string { return env[k] }, io.Discard, logs, deps{
			newKube:   func() (kubernetes.Interface, error) { return cs, nil },
			listening: func(addr string) { addrc <- addr },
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

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get("http://" + addr + "/healthz")
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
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
		newKube: func() (kubernetes.Interface, error) { return fake.NewClientset(), nil },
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
