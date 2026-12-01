package handler

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const podNS = "hub-u-abcdefghij"

func podService(name string, managed bool, ports ...int32) *corev1.Service {
	s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: podNS, Labels: map[string]string{}}}
	if managed {
		s.Labels[labelManaged] = "true"
	}
	for _, p := range ports {
		s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Port: p})
	}
	return s
}

// syncedPodServices starts the real informer on a fake clientset and waits
// for its first sync.
func syncedPodServices(t *testing.T, objs ...*corev1.Service) PodServices {
	t.Helper()
	cs := fake.NewClientset()
	for _, o := range objs {
		_, err := cs.CoreV1().Services(o.Namespace).Create(context.Background(), o, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ps := NewPodServices(ctx, cs)
	require.Eventually(t, ps.HasSynced, 5*time.Second, 10*time.Millisecond)
	return ps
}

func newPodHandler(t *testing.T, b *backend, ps PodServices) (http.Handler, *targets) {
	t.Helper()
	tg := &targets{addr: b.srv.Listener.Addr().String()}
	return mustNew(t, Options{Namespace: ns, ServiceTarget: tg.fn, PodServices: ps}), tg
}

func TestSvcPodNamespace(t *testing.T) {
	b := newBackend(t)
	ps := syncedPodServices(t,
		podService("pod-aaaaaaaaaa", true, 8888, 6006),
		podService("pod-bbbbbbbbbb", false, 8888),
	)
	h, tg := newPodHandler(t, b, ps)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/svc/"+podNS+"/pod-aaaaaaaaaa/8888/p/x/lab/tree?token=t&a=%2F", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "GET /p/x/lab/tree?token=t&a=%2F", rec.Body.String())
	require.Equal(t, []string{podNS + "/pod-aaaaaaaaaa:8888"}, tg.calls)

	for path, want := range map[string]int{
		"/svc/" + podNS + "/pod-aaaaaaaaaa/9999/":    http.StatusNotFound, // undeclared port
		"/svc/" + podNS + "/pod-bbbbbbbbbb/8888/":    http.StatusNotFound, // not hub-managed
		"/svc/" + podNS + "/pod-cccccccccc/8888/":    http.StatusNotFound, // missing
		"/svc/hub-u-ABCDEFGHIJ/pod-aaaaaaaaaa/8888/": http.StatusForbidden,
		"/svc/hub-u-abc/pod-aaaaaaaaaa/8888/":        http.StatusForbidden,
		"/svc/kube-system/kube-dns/53/":              http.StatusForbidden,
		"/svc/default/pod-aaaaaaaaaa/8888/":          http.StatusForbidden,
		"/svc/" + podNS + "/Pod_A/8888/":             http.StatusBadRequest,
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, want, rec.Code, path)
		if want == http.StatusNotFound {
			require.Contains(t, rec.Body.String(), "no such pod service or port", path)
		}
	}
	require.Len(t, tg.calls, 1, "refused requests are never proxied")
}

// Cookie and Authorization pass through to pods too: apps such as Jupyter
// need their own cookies and tokens. The hub strips its own credentials
// before the request reaches the agent (spec 13 §10.2).
func TestSvcPodNamespacePassesAppCredentials(t *testing.T) {
	b := newBackend(t)
	h, _ := newPodHandler(t, b, syncedPodServices(t, podService("pod-aaaaaaaaaa", true, 8888)))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	for _, path := range []string{"/svc/" + podNS + "/pod-aaaaaaaaaa/8888/x", "/svc/" + ns + "/inf-a/8000/x"} {
		req, err := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		require.NoError(t, err)
		req.Header.Set("Cookie", "hub_session=secret")
		req.Header.Set("Authorization", "Bearer hub_pat_x")
		req.Header.Set("X-Hub-Identity-User", "alice")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode, path)
		got := b.last(t)
		require.Empty(t, got.Header.Get("X-Hub-Identity-User"), path)
		require.Equal(t, "hub_session=secret", got.Header.Get("Cookie"), path)
		require.Equal(t, "Bearer hub_pat_x", got.Header.Get("Authorization"), path)
	}
}

func TestSvcPodNamespaceUpgrade(t *testing.T) {
	b := newBackend(t)
	h, _ := newPodHandler(t, b, syncedPodServices(t, podService("pod-aaaaaaaaaa", true, 8888)))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	echoOverWebSocket(t, http.DefaultClient, "ws"+strings.TrimPrefix(srv.URL, "http")+"/svc/"+podNS+"/pod-aaaaaaaaaa/8888/ws")
}

type unsyncedPodServices struct{}

func (unsyncedPodServices) HasSynced() bool                             { return false }
func (unsyncedPodServices) Get(string, string) (*corev1.Service, error) { return nil, nil }

func TestSvcPodNamespaceBeforeSync(t *testing.T) {
	b := newBackend(t)
	for name, ps := range map[string]PodServices{"unsynced": unsyncedPodServices{}, "none": nil} {
		h, tg := newPodHandler(t, b, ps)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/svc/"+podNS+"/pod-aaaaaaaaaa/8888/", nil))
		require.Equal(t, http.StatusServiceUnavailable, rec.Code, name)
		require.Equal(t, "1", rec.Header().Get("Retry-After"), name)

		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/svc/"+ns+"/inf-a/8000/v1/models", nil))
		require.Equal(t, http.StatusOK, rec.Code, name)
		require.Equal(t, []string{ns + "/inf-a:8000"}, tg.calls, name)
	}
}
