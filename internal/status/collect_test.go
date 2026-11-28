package status

import (
	"context"
	"errors"
	"testing"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	agentsync "github.com/jxdn/gpucloud-agent/internal/sync"
)

func node(name string, gpus string) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	n.Status.Allocatable = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("8"),
		corev1.ResourceMemory: resource.MustParse("32Gi"),
	}
	if gpus != "" {
		n.Status.Allocatable[GPUResource] = resource.MustParse(gpus)
	}
	return n
}

// fakeCluster is a fake clientset with these nodes and Kubernetes version.
func fakeCluster(gitVersion string, nodes ...*corev1.Node) *fake.Clientset {
	objs := make([]runtime.Object, len(nodes))
	for i, n := range nodes {
		objs[i] = n
	}
	cs := fake.NewClientset(objs...)
	cs.Discovery().(*fakediscovery.FakeDiscovery).FakedServerVersion = &version.Info{GitVersion: gitVersion}
	return cs
}

func TestCollect(t *testing.T) {
	cs := fakeCluster("v1.34.2", node("cpu-1", ""), node("gpu-1", "4"), node("gpu-2", "2"))
	st, err := NewCollector(cs, "v0.1.0").Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, api.AgentStatus{
		AgentVersion:       "v0.1.0",
		KubernetesVersion:  "v1.34.2",
		NodeCount:          3,
		GPUAllocatable:     6,
		Endpoints:          []api.EndpointStatus{},
		PresentEndpointIDs: []string{},
	}, st)
}

func TestCollectNoNodes(t *testing.T) {
	st, err := NewCollector(fakeCluster("v1.34.2"), "dev").Collect(context.Background())
	require.NoError(t, err)
	require.Zero(t, st.NodeCount)
	require.Zero(t, st.GPUAllocatable)
	require.NotNil(t, st.Endpoints, "encoded as [], not null")
	require.NotNil(t, st.PresentEndpointIDs)
}

type fixedSync agentsync.State

func (f fixedSync) State() agentsync.State { return agentsync.State(f) }

func TestCollectWithSync(t *testing.T) {
	src := NewCollector(fakeCluster("v1.34.2"), "dev").WithSync(fixedSync{AppliedRevision: 7, ApplyError: "apply Deployment/inf-a: boom"})
	st, err := src.Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(7), st.AppliedRevision)
	require.Equal(t, "apply Deployment/inf-a: boom", st.ApplyError)
}

func TestCollectPages(t *testing.T) {
	cs := fakeCluster("v1.34.2")
	var calls []metav1.ListOptions
	cs.PrependReactor("list", "nodes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		opts := a.(k8stesting.ListActionImpl).ListOptions
		calls = append(calls, opts)
		if opts.Continue == "" {
			return true, &corev1.NodeList{
				ListMeta: metav1.ListMeta{Continue: "page-2"},
				Items:    []corev1.Node{*node("a", "1"), *node("b", "")},
			}, nil
		}
		return true, &corev1.NodeList{Items: []corev1.Node{*node("c", "8")}}, nil
	})
	st, err := NewCollector(cs, "dev").Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, st.NodeCount)
	require.Equal(t, 9, st.GPUAllocatable)
	require.Len(t, calls, 2)
	require.Equal(t, int64(nodePageSize), calls[0].Limit)
	require.Equal(t, "page-2", calls[1].Continue)
}

func TestCollectErrors(t *testing.T) {
	boom := errors.New("apiserver unreachable")

	cs := fakeCluster("v1.34.2")
	cs.PrependReactor("get", "version", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
	_, err := NewCollector(cs, "dev").Collect(context.Background())
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "server version")

	cs = fakeCluster("v1.34.2")
	cs.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
	_, err = NewCollector(cs, "dev").Collect(context.Background())
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "list nodes")
}

func TestNodeGPUs(t *testing.T) {
	require.Equal(t, 0, NodeGPUs(node("n", "")))
	require.Equal(t, 0, NodeGPUs(node("n", "0")))
	require.Equal(t, 8, NodeGPUs(node("n", "8")))
	require.Equal(t, 0, NodeGPUs(node("n", "-1")))
	require.Equal(t, 0, NodeGPUs(&corev1.Node{}))
}
