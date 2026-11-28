package status

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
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

// testNS is the workloads namespace in these tests.
const testNS = "hub-workloads"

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
	st, err := NewCollector(cs, testNS, "v0.1.0").Collect(context.Background())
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
	st, err := NewCollector(fakeCluster("v1.34.2"), testNS, "dev").Collect(context.Background())
	require.NoError(t, err)
	require.Zero(t, st.NodeCount)
	require.Zero(t, st.GPUAllocatable)
	require.NotNil(t, st.Endpoints, "encoded as [], not null")
	require.NotNil(t, st.PresentEndpointIDs)
}

type fixedSync agentsync.State

func (f fixedSync) State() agentsync.State { return agentsync.State(f) }

func TestCollectWithSync(t *testing.T) {
	src := NewCollector(fakeCluster("v1.34.2"), testNS, "dev").WithSync(fixedSync{AppliedRevision: 7, ApplyError: "apply Deployment/inf-a: boom"})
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
	st, err := NewCollector(cs, testNS, "dev").Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, st.NodeCount)
	require.Equal(t, 9, st.GPUAllocatable)
	require.Len(t, calls, 2)
	require.Equal(t, int64(pageSize), calls[0].Limit)
	require.Equal(t, "page-2", calls[1].Continue)
}

func TestCollectErrors(t *testing.T) {
	boom := errors.New("apiserver unreachable")

	cs := fakeCluster("v1.34.2")
	cs.PrependReactor("get", "version", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
	_, err := NewCollector(cs, testNS, "dev").Collect(context.Background())
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "server version")

	cs = fakeCluster("v1.34.2")
	cs.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
	_, err = NewCollector(cs, testNS, "dev").Collect(context.Background())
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

// managed returns labels the hub puts on endpoint objects and their pods.
func managed(endpointID string) map[string]string {
	return map[string]string{agentsync.LabelManaged: "true", agentsync.LabelEndpointID: endpointID, "app.kubernetes.io/name": "inference"}
}

func managedDeployment(ns, name, endpointID string, replicas, ready int32) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: managed(endpointID)},
		Spec:       appsv1.DeploymentSpec{Replicas: &replicas},
		Status:     appsv1.DeploymentStatus{ReadyReplicas: ready},
	}
}

func managedPod(ns, name, endpointID string, cs corev1.ContainerStatus) *corev1.Pod {
	p := pod(name, cs)
	p.Namespace, p.Labels = ns, managed(endpointID)
	return &p
}

func TestCollectEndpoints(t *testing.T) {
	const (
		epReady   = "ep-aaaaaaaaaa"
		epPulling = "ep-bbbbbbbbbb"
		epMissing = "ep-cccccccccc" // applied, but its Deployment is gone (or not created yet)
		epOld     = "ep-dddddddddd" // being deleted: still present, no longer desired
	)
	unmanaged := managedDeployment(testNS, "hand-made", "ep-eeeeeeeeee", 1, 1)
	unmanaged.Labels = map[string]string{agentsync.LabelEndpointID: "ep-eeeeeeeeee"}
	cs := fakeCluster("v1.34.2", node("cpu-1", ""))
	for _, o := range []runtime.Object{
		managedDeployment(testNS, "inf-ready", epReady, 1, 1),
		managedDeployment(testNS, "inf-pulling", epPulling, 1, 0),
		managedDeployment(testNS, "inf-old", epOld, 1, 1),
		managedDeployment(testNS, "inf-junk", "not-an-id", 1, 0), // never reported: the hub would refuse the report
		managedDeployment("default", "inf-elsewhere", "ep-ffffffffff", 1, 1),
		unmanaged,
		managedPod(testNS, "inf-ready-1", epReady, running(true, true)),
		managedPod(testNS, "inf-pulling-1", epPulling, waiting("ContainerCreating", "", 0)),
		managedPod(testNS, "inf-old-1", epOld, running(true, true)),
		managedPod("default", "inf-elsewhere-1", epPulling, waiting("ImagePullBackOff", "not ours", 0)),
	} {
		require.NoError(t, cs.Tracker().Add(o))
	}

	c := NewCollector(cs, testNS, "dev").WithSync(fixedSync{AppliedRevision: 4, EndpointIDs: []string{epReady, epPulling, epMissing}})
	c.now = func() time.Time { return testNow }
	st, err := c.Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(4), st.AppliedRevision)
	require.Equal(t, []string{epReady, epPulling, epOld}, st.PresentEndpointIDs, "sorted, managed, in the workloads namespace, well-formed")
	require.Equal(t, []api.EndpointStatus{
		{ID: epReady, Phase: api.PhaseReady, Replicas: 1, ReadyReplicas: 1},
		{ID: epPulling, Phase: api.PhaseDeploying, Replicas: 1, Message: "0/1 ready: pulling image"},
		{ID: epMissing, Phase: api.PhaseDeploying, Message: "creating deployment"},
	}, st.Endpoints, "one per applied endpoint, in the applied order")
	require.NoError(t, st.Validate())

	var lists []string
	for _, a := range cs.Actions() {
		if l, ok := a.(k8stesting.ListActionImpl); ok && l.GetResource().Resource != "nodes" {
			lists = append(lists, l.GetResource().Resource+" "+l.GetNamespace()+" "+l.GetListRestrictions().Labels.String())
			require.Equal(t, int64(pageSize), l.ListOptions.Limit)
		}
	}
	require.Equal(t, []string{
		"deployments hub-workloads hub.local/managed=true",
		"pods hub-workloads hub.local/managed=true",
	}, lists)
}

func TestCollectNoAppliedEndpointsSkipsPods(t *testing.T) {
	cs := fakeCluster("v1.34.2")
	require.NoError(t, cs.Tracker().Add(managedDeployment(testNS, "inf-old", "ep-dddddddddd", 1, 1)))
	st, err := NewCollector(cs, testNS, "dev").WithSync(fixedSync{AppliedRevision: 9}).Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"ep-dddddddddd"}, st.PresentEndpointIDs)
	require.Equal(t, []api.EndpointStatus{}, st.Endpoints)
	for _, a := range cs.Actions() {
		require.NotEqual(t, "pods", a.GetResource().Resource)
	}
}

// TestCollectReadsSyncStateFirst checks the order behind deletion
// completion: the applied revision is read before the Deployments are
// listed, so a reported revision is never newer than the listed objects.
func TestCollectReadsSyncStateFirst(t *testing.T) {
	cs := fakeCluster("v1.34.2")
	var order []string
	cs.PrependReactor("list", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		order = append(order, "list deployments")
		return false, nil, nil
	})
	src := NewCollector(cs, testNS, "dev").WithSync(syncFunc(func() agentsync.State {
		order = append(order, "sync state")
		return agentsync.State{}
	}))
	_, err := src.Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"sync state", "list deployments"}, order)
}

type syncFunc func() agentsync.State

func (f syncFunc) State() agentsync.State { return f() }

func TestCollectWorkloadPages(t *testing.T) {
	cs := fakeCluster("v1.34.2")
	cs.PrependReactor("list", "deployments", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.ListActionImpl).ListOptions.Continue == "" {
			return true, &appsv1.DeploymentList{ListMeta: metav1.ListMeta{Continue: "d2"},
				Items: []appsv1.Deployment{*managedDeployment(testNS, "inf-b", "ep-bbbbbbbbbb", 1, 0)}}, nil
		}
		return true, &appsv1.DeploymentList{Items: []appsv1.Deployment{
			*managedDeployment(testNS, "inf-a", "ep-aaaaaaaaaa", 1, 1),
			*managedDeployment(testNS, "inf-a-dup", "ep-aaaaaaaaaa", 3, 0), // same ID: the first wins
		}}, nil
	})
	cs.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.ListActionImpl).ListOptions.Continue == "" {
			return true, &corev1.PodList{ListMeta: metav1.ListMeta{Continue: "p2"},
				Items: []corev1.Pod{*managedPod(testNS, "inf-b-1", "ep-bbbbbbbbbb", running(false, false))}}, nil
		}
		return true, &corev1.PodList{Items: []corev1.Pod{*managedPod(testNS, "inf-a-1", "ep-aaaaaaaaaa", running(true, true))}}, nil
	})
	st, err := NewCollector(cs, testNS, "dev").WithSync(fixedSync{EndpointIDs: []string{"ep-aaaaaaaaaa", "ep-bbbbbbbbbb"}}).
		Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{"ep-aaaaaaaaaa", "ep-bbbbbbbbbb"}, st.PresentEndpointIDs)
	require.Equal(t, []api.EndpointStatus{
		{ID: "ep-aaaaaaaaaa", Phase: api.PhaseReady, Replicas: 1, ReadyReplicas: 1},
		{ID: "ep-bbbbbbbbbb", Phase: api.PhaseDeploying, Replicas: 1, Message: "0/1 ready: starting (startup probe)"},
	}, st.Endpoints)
}

func TestCollectWorkloadErrors(t *testing.T) {
	boom := errors.New("forbidden")
	for _, resource := range []string{"deployments", "pods"} {
		t.Run(resource, func(t *testing.T) {
			cs := fakeCluster("v1.34.2")
			cs.PrependReactor("list", resource, func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
			_, err := NewCollector(cs, testNS, "dev").WithSync(fixedSync{EndpointIDs: []string{"ep-aaaaaaaaaa"}}).Collect(context.Background())
			require.ErrorIs(t, err, boom, "no partial report: an empty presentEndpointIds would finish deletions early")
			require.ErrorContains(t, err, "list "+resource)
		})
	}
}
