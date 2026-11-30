package status

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	agentsync "github.com/jxdn/gpucloud-agent/internal/sync"
)

var h100Labels = map[string]string{
	LabelGPUProduct: "NVIDIA-H100-80GB-HBM3", LabelGPUMemory: "81559", LabelGPUFamily: "hopper",
	LabelGPUComputeMajor: "9", LabelGPUComputeMinor: "0",
	LabelCUDARuntimeMajor: "12", LabelCUDARuntimeMinor: "8",
	LabelDriverVersionFull: "570.124.06", LabelGPUSharing: "none",
}

func gpuNode(name, gpus string, labels map[string]string) *corev1.Node {
	n := node(name, gpus)
	n.Labels = labels
	n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	return n
}

func TestNodeInventory(t *testing.T) {
	deprecated := map[string]string{
		LabelGPUProduct: "NVIDIA-A40", LabelGPUMemory: "46068",
		LabelCUDARuntimeMajorV1: "12", LabelCUDARuntimeMinorV1: "4",
		LabelDriverMajorV1: "550", LabelDriverMinorV1: "54", LabelDriverRevV1: "15",
		LabelGPUSharing: "time-slicing", LabelGPUReplicas: "4",
	}
	bad := map[string]string{LabelGPUProduct: "NVIDIA-B200", LabelGPUMemory: "lots", LabelCUDARuntimeMajor: "x"}
	cordoned := gpuNode("c", "8", nil)
	cordoned.Spec.Unschedulable = true
	cordoned.Status.Conditions[0].Status = corev1.ConditionFalse
	tests := []struct {
		name      string
		n         *corev1.Node
		allocated int
		want      api.NodeInventory
	}{
		{"new labels", gpuNode("h", "4", h100Labels), 3, api.NodeInventory{
			Name: "h", Ready: true, GPUProduct: "NVIDIA-H100-80GB-HBM3", GPUMemoryMiB: 81559, GPUFamily: "hopper",
			ComputeMajor: 9, CUDAMajor: 12, CUDAMinor: 8, DriverVersion: "570.124.06", SharingStrategy: "none",
			GPUAllocatable: 4, GPUAllocated: 3, CPUAllocatableMilli: 8000, MemoryAllocatableBytes: 32 << 30}},
		{"deprecated fallbacks", gpuNode("a", "4", deprecated), 0, api.NodeInventory{
			Name: "a", Ready: true, GPUProduct: "NVIDIA-A40", GPUMemoryMiB: 46068, CUDAMajor: 12, CUDAMinor: 4,
			DriverVersion: "550.54.15", SharingStrategy: "time-slicing", GPUReplicas: 4,
			GPUAllocatable: 4, CPUAllocatableMilli: 8000, MemoryAllocatableBytes: 32 << 30}},
		{"bad ints are 0", gpuNode("b", "8", bad), 0, api.NodeInventory{
			Name: "b", Ready: true, GPUProduct: "NVIDIA-B200", GPUAllocatable: 8, CPUAllocatableMilli: 8000, MemoryAllocatableBytes: 32 << 30}},
		{"no product label: no GPU fields", gpuNode("x", "2", nil), 1, api.NodeInventory{
			Name: "x", Ready: true, GPUAllocatable: 2, GPUAllocated: 1, CPUAllocatableMilli: 8000, MemoryAllocatableBytes: 32 << 30}},
		{"0 GPUs: no GPU fields", gpuNode("z", "", h100Labels), 0, api.NodeInventory{
			Name: "z", Ready: true, CPUAllocatableMilli: 8000, MemoryAllocatableBytes: 32 << 30}},
		{"cordoned and not ready", cordoned, 0, api.NodeInventory{
			Name: "c", Unschedulable: true, GPUAllocatable: 8, CPUAllocatableMilli: 8000, MemoryAllocatableBytes: 32 << 30}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { require.Equal(t, tt.want, nodeInventory(tt.n, tt.allocated)) })
	}
}

// allowSSAR makes every SelfSubjectAccessReview answer allowed, counting them.
func allowSSAR(cs *fake.Clientset, allowed bool, calls *int) {
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		*calls++
		r := a.(k8stesting.CreateAction).GetObject().(*authv1.SelfSubjectAccessReview).DeepCopy()
		r.Status.Allowed = allowed
		return true, r, nil
	})
}

func gpuWorkload(ns, name, nodeName string, gpus string, phase corev1.PodPhase) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: corev1.PodSpec{NodeName: nodeName,
		Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{GPUResource: resource.MustParse(gpus)}}}}}}
	p.Status.Phase = phase
	return p
}

func podObjLabels(id string) map[string]string {
	return map[string]string{agentsync.LabelManaged: "true", agentsync.LabelPodID: id}
}

func TestCollectPods(t *testing.T) {
	const ns1, ns2 = "hub-u-abcdefghij", "hub-u-bbbbbbbbbb"
	wffc := storagev1.VolumeBindingWaitForFirstConsumer
	yes := true
	cs := fakeCluster("v1.34.2", gpuNode("gpu-1", "4", h100Labels), gpuNode("gpu-2", "8", h100Labels), node("cpu-1", ""))
	running := gpuPod(time.Hour, corev1.ContainerStatus{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
	running.Namespace, running.Name, running.Labels = ns1, "pod-aaaaaaaaaa-0", podObjLabels("pod-aaaaaaaaaa")
	for _, o := range []runtime.Object{
		gpuWorkload("ml", "train-1", "gpu-1", "2", corev1.PodRunning),
		gpuWorkload("ml", "train-2", "gpu-1", "1", corev1.PodPending),
		gpuWorkload("ml", "done", "gpu-1", "4", corev1.PodSucceeded), // holds nothing
		gpuWorkload("ml", "queued", "", "8", corev1.PodPending),      // not scheduled
		gpuWorkload("ml", "big", "gpu-2", "8", corev1.PodRunning),
		running,
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "local-path", Annotations: map[string]string{annotationDefaultClass: "true"}},
			Provisioner: "rancher.io/local-path", VolumeBindingMode: &wffc},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "ceph"}, Provisioner: "rbd.csi.ceph.com", AllowVolumeExpansion: &yes},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns1, Labels: map[string]string{agentsync.LabelManaged: "true"}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns2, Labels: map[string]string{agentsync.LabelManaged: "true"}},
			Status: corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "hub-workloads", Labels: map[string]string{agentsync.LabelManaged: "true"}}},
		&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: ns1, Name: "pod-aaaaaaaaaa", Labels: podObjLabels("pod-aaaaaaaaaa")}},
		&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: ns1, Name: "pod-cccccccccc", Labels: podObjLabels("pod-cccccccccc")}},                // StatefulSet only
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: ns2, Name: "pod-dddddddddd-data", Labels: podObjLabels("pod-dddddddddd")}}, // PVC only
		&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod-eeeeeeeeee", Labels: podObjLabels("pod-eeeeeeeeee")}},          // not a pods namespace
	} {
		require.NoError(t, cs.Tracker().Add(o))
	}
	var ssar int
	allowSSAR(cs, true, &ssar)

	c := NewCollector(cs, testNS, "dev").WithSync(fixedSync{AppliedRevision: 3, Pods: []agentsync.PodRef{
		{ID: "pod-aaaaaaaaaa", Namespace: ns1, Replicas: 1},
		{ID: "pod-bbbbbbbbbb", Namespace: ns1, Replicas: 1}, // not created yet
		{ID: "pod-dddddddddd", Namespace: ns2, Replicas: 0},
	}})
	c.now = func() time.Time { return testNow }
	st, err := c.Collect(context.Background())
	require.NoError(t, err)
	require.True(t, st.PodsSupported)
	require.Equal(t, 2, ssar, "create namespaces and bind hub-pod-user")

	require.Len(t, st.Nodes, 3)
	require.Equal(t, "cpu-1", st.Nodes[0].Name)
	require.Equal(t, [2]int{4, 3}, [2]int{st.Nodes[1].GPUAllocatable, st.Nodes[1].GPUAllocated}, "gpu-1: 2+1, not the finished pod")
	require.Equal(t, [2]int{8, 8}, [2]int{st.Nodes[2].GPUAllocatable, st.Nodes[2].GPUAllocated})
	require.Equal(t, "NVIDIA-H100-80GB-HBM3", st.Nodes[2].GPUProduct)
	require.Equal(t, []api.StorageClassInfo{
		{Name: "ceph", Provisioner: "rbd.csi.ceph.com", AllowVolumeExpansion: true},
		{Name: "local-path", Provisioner: "rancher.io/local-path", Default: true, VolumeBindingMode: "WaitForFirstConsumer", NodeLocal: true},
	}, st.StorageClasses)
	require.Equal(t, []string{"pod-aaaaaaaaaa", "pod-cccccccccc", "pod-dddddddddd"}, st.PresentPodIDs)
	require.Equal(t, []string{ns1, ns2}, st.PresentNamespaces, "Terminating included, hub-workloads not")

	require.Len(t, st.Pods, 3)
	require.Equal(t, api.PodRunning, st.Pods[0].Phase)
	require.Equal(t, "gpu-1", st.Pods[0].Node)
	require.Equal(t, api.PodPending, st.Pods[1].Phase)
	require.Equal(t, "creating", st.Pods[1].Message)
	require.Equal(t, api.PodStopped, st.Pods[2].Phase)
	require.NoError(t, st.Validate())

	// The answer is cached for 5 minutes.
	_, err = c.Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, ssar)
	c.now = func() time.Time { return testNow.Add(podsCheckTTL) }
	_, err = c.Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, 4, ssar)
}

// On a cluster with the old install manifest the SSAR says no: the report
// has no pod fields, and none of the lists the old RBAC can't make happen.
func TestCollectWithoutPodsRBAC(t *testing.T) {
	cs := fakeCluster("v1.34.2", gpuNode("gpu-1", "4", h100Labels))
	var ssar int
	allowSSAR(cs, false, &ssar)
	st, err := NewCollector(cs, testNS, "dev").WithSync(fixedSync{Pods: []agentsync.PodRef{{ID: "pod-aaaaaaaaaa", Namespace: "hub-u-abcdefghij", Replicas: 1}}}).
		Collect(context.Background())
	require.NoError(t, err)
	require.False(t, st.PodsSupported)
	require.Equal(t, 1, ssar, "stops at the first denial")
	require.Nil(t, st.Nodes)
	require.Nil(t, st.Pods)
	for _, a := range cs.Actions() {
		require.NotContains(t, []string{"pods", "statefulsets", "persistentvolumeclaims", "namespaces", "storageclasses"}, a.GetResource().Resource)
	}

	// An SSAR error is false too, not a failed report.
	cs = fakeCluster("v1.34.2")
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("timeout")
	})
	st, err = NewCollector(cs, testNS, "dev").Collect(context.Background())
	require.NoError(t, err)
	require.False(t, st.PodsSupported)
}

// Any failed list fails the whole report.
func TestCollectPodsErrors(t *testing.T) {
	boom := errors.New("forbidden")
	for _, resource := range []string{"pods", "storageclasses", "namespaces", "statefulsets", "persistentvolumeclaims"} {
		t.Run(resource, func(t *testing.T) {
			cs := fakeCluster("v1.34.2")
			var ssar int
			allowSSAR(cs, true, &ssar)
			cs.PrependReactor("list", resource, func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
			_, err := NewCollector(cs, testNS, "dev").Collect(context.Background())
			require.ErrorIs(t, err, boom, "no partial report: an empty presentPodIds would drop tombstones")
		})
	}
}

// Nodes and StorageClasses over the cap are cut by name; pod lists over it
// fail the report instead.
func TestCollectPodsCaps(t *testing.T) {
	defer func(n, s, p int) { maxNodes, maxStorageClasses, maxPods = n, s, p }(maxNodes, maxStorageClasses, maxPods)
	maxNodes, maxStorageClasses, maxPods = 2, 1, 1
	cs := fakeCluster("v1.34.2", node("c", ""), node("a", ""), node("b", ""))
	for _, o := range []runtime.Object{
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "z"}, Provisioner: "p"},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "y"}, Provisioner: "p"},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "hub-u-abcdefghij", Name: "pod-aaaaaaaaaa-data", Labels: podObjLabels("pod-aaaaaaaaaa")}},
	} {
		require.NoError(t, cs.Tracker().Add(o))
	}
	var ssar int
	allowSSAR(cs, true, &ssar)
	st, err := NewCollector(cs, testNS, "dev").Collect(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, st.NodeCount)
	require.Equal(t, []string{"a", "b"}, []string{st.Nodes[0].Name, st.Nodes[1].Name})
	require.Len(t, st.Nodes, 2)
	require.Equal(t, []api.StorageClassInfo{{Name: "y", Provisioner: "p"}}, st.StorageClasses)

	require.NoError(t, cs.Tracker().Add(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: "hub-u-abcdefghij", Name: "pod-bbbbbbbbbb", Labels: podObjLabels("pod-bbbbbbbbbb")}}))
	c := NewCollector(cs, testNS, "dev")
	_, err = c.Collect(context.Background())
	require.ErrorContains(t, err, "not reporting a partial list")
}
