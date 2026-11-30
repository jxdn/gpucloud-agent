package status

import (
	"strings"
	"testing"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const gpuPodID = "pod-aaaaaaaaaa"

// gpuPod is <podId>-0, scheduled `ago` before testNow, with app containers cs.
func gpuPod(ago time.Duration, cs ...corev1.ContainerStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: gpuPodID + "-0", Namespace: "hub-u-abcdefghij", UID: "uid-1"},
		Spec:       corev1.PodSpec{NodeName: "gpu-1"},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(testNow.Add(-ago))}},
			ContainerStatuses: cs,
		},
	}
}

func pendingPVC(selectedNode string) *corev1.PersistentVolumeClaim {
	p := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: gpuPodID + "-data"}}
	p.Status.Phase = corev1.ClaimPending
	if selectedNode != "" {
		p.Annotations = map[string]string{AnnotationSelectedNode: selectedNode}
	}
	return p
}

func pvcEvent(typ, reason, msg string, ago time.Duration) corev1.Event {
	return corev1.Event{Type: typ, Reason: reason, Message: msg, LastTimestamp: metav1.NewTime(testNow.Add(-ago))}
}

func TestComputePod(t *testing.T) {
	sts := &appsv1.StatefulSet{}
	bound := &corev1.PersistentVolumeClaim{Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	unsched := unschedulablePod(gpuPodID+"-0", time.Minute)
	provFail := []corev1.Event{
		pvcEvent(corev1.EventTypeNormal, "Provisioning", "external provisioner is provisioning", 3*time.Minute),
		pvcEvent(corev1.EventTypeWarning, "ProvisioningFailed", "storageclass \"fast\" not found", 2*time.Minute),
	}
	wffc := []corev1.Event{pvcEvent(corev1.EventTypeNormal, "WaitForFirstConsumer", "waiting for first consumer", time.Minute)}
	wfps := []corev1.Event{pvcEvent(corev1.EventTypeNormal, "WaitForPodScheduled", "waiting for pod to be scheduled", time.Minute)}
	tests := []struct {
		name  string
		in    PodInputs
		phase api.PodPhase
		msg   string
	}{
		// 1-3
		{"1 stopped", PodInputs{DesiredReplicas: 0, StatefulSet: sts}, api.PodStopped, ""},
		{"2 stopping", PodInputs{DesiredReplicas: 0, StatefulSet: sts, Pod: gpuPod(time.Hour, running(true, true))}, api.PodStopping, ""},
		{"3 no statefulset", PodInputs{DesiredReplicas: 1}, api.PodPending, "creating"},
		// 4
		{"4 disk, pod unscheduled", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: pendingPVC(""), PVCEvents: provFail},
			api.PodPending, `waiting for disk: storageclass "fast" not found`},
		{"4 disk, no pod yet", PodInputs{DesiredReplicas: 1, StatefulSet: sts, PVC: pendingPVC(""), PVCEvents: provFail},
			api.PodPending, `waiting for disk: storageclass "fast" not found`},
		{"4 disk, scheduled over 2 min ago", PodInputs{DesiredReplicas: 1, StatefulSet: sts,
			Pod: gpuPod(3*time.Minute, waiting("ContainerCreating", "", 0)), PVC: pendingPVC(""), PVCEvents: provFail},
			api.PodPending, `waiting for disk: storageclass "fast" not found`},
		{"4 disk, scheduled over 2 min ago, events expired", PodInputs{DesiredReplicas: 1, StatefulSet: sts,
			Pod: gpuPod(3*time.Minute, waiting("ContainerCreating", "", 0)), PVC: pendingPVC("")},
			api.PodPending, "waiting for disk (PVC still Pending)"},
		{"4 no events, unscheduled: 5 applies", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: pendingPVC("")},
			api.PodPending, "waiting for a free GPU: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu."},
		{"4 not yet: scheduled 1 min ago", PodInputs{DesiredReplicas: 1, StatefulSet: sts,
			Pod: gpuPod(time.Minute, waiting("ContainerCreating", "", 0)), PVC: pendingPVC(""), PVCEvents: provFail},
			api.PodPulling, "pulling image or starting (1m)"},
		{"4 not on WaitForFirstConsumer: 5 applies", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: pendingPVC(""), PVCEvents: wffc},
			api.PodPending, "waiting for a free GPU: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu."},
		{"4 not on WaitForPodScheduled (local-path): 5 applies", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: pendingPVC(""), PVCEvents: wfps},
			api.PodPending, "waiting for a free GPU: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu."},
		// 5
		{"5 unschedulable", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: bound},
			api.PodPending, "waiting for a free GPU: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu."},
		{"5 disk on a node", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: func() *corev1.PersistentVolumeClaim {
			p := pendingPVC("gpu-2")
			p.Status.Phase = corev1.ClaimBound
			return p
		}()}, api.PodPending, "waiting for a free GPU: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu. (disk lives on node gpu-2)"},
		// 6
		{"6 invalid image", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Minute, waiting("InvalidImageName", "bad ref", 0))},
			api.PodFailed, "InvalidImageName: bad ref"},
		{"6 config error", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Minute, waiting("CreateContainerConfigError", "secret missing", 0))},
			api.PodFailed, "CreateContainerConfigError: secret missing"},
		// 7, 8
		{"7 pull failing over 10 min", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(11*time.Minute, waiting("ImagePullBackOff", "not found", 0))},
			api.PodFailed, "ImagePullBackOff: not found"},
		{"8 pull retrying", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(4*time.Minute, waiting("ErrImagePull", "i/o timeout", 0))},
			api.PodPulling, "retrying: i/o timeout"},
		// 9
		{"9 creating", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(3*time.Minute+30*time.Second, waiting("ContainerCreating", "", 0))},
			api.PodPulling, "pulling image or starting (3m)"},
		{"9 initializing", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(0, waiting("PodInitializing", "", 0))},
			api.PodPulling, "pulling image or starting (0m)"},
		// 10
		{"10 crash loop OOM", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Hour,
			crashLoop(3, &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}))},
			api.PodFailed, "CrashLoopBackOff: OOMKilled (the GPU is still held: stop the pod to free it)"},
		{"10 crash loop exit code", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Hour,
			crashLoop(5, &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1}))},
			api.PodFailed, "CrashLoopBackOff: exit code 1 (the GPU is still held: stop the pod to free it)"},
		{"10 not yet: 2 restarts", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Hour,
			crashLoop(2, &corev1.ContainerStateTerminated{ExitCode: 1}))},
			api.PodPending, "restarting (CrashLoopBackOff, 2 restarts)"},
		// 11, 12
		{"11 running", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Hour, running(true, false)), PVC: bound}, api.PodRunning, ""},
		{"12 no pod yet", PodInputs{DesiredReplicas: 1, StatefulSet: sts}, api.PodPending, "creating pod"},
		{"12 no container status", PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Second)}, api.PodPending, "creating container"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.ID = gpuPodID
			got := ComputePod(tt.in, testNow)
			require.Equal(t, gpuPodID, got.ID)
			require.Equal(t, tt.phase, got.Phase)
			require.Equal(t, tt.msg, got.Message)
			require.True(t, api.ReportablePodPhase(got.Phase))
		})
	}
}

func TestComputePodFields(t *testing.T) {
	started := metav1.NewTime(testNow.Add(-30 * time.Minute).In(time.FixedZone("SGT", 8*3600)))
	cs := running(true, true)
	cs.State.Running.StartedAt = started
	cs.RestartCount = 2
	cs.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}
	p := gpuPod(time.Hour, cs)
	got := ComputePod(PodInputs{ID: gpuPodID, DesiredReplicas: 1, StatefulSet: &appsv1.StatefulSet{}, Pod: p}, testNow)
	require.Equal(t, "gpu-1", got.Node)
	require.Equal(t, "uid-1", got.UID)
	require.Equal(t, testNow.Add(-time.Hour), *got.ScheduledAt)
	require.Equal(t, time.UTC, got.RunningAt.Location())
	require.Equal(t, testNow.Add(-30*time.Minute), *got.RunningAt)
	require.Nil(t, got.EndedAt)
	require.Equal(t, 2, got.Restarts)
	require.Equal(t, "OOMKilled", got.LastTermination)

	// Stopping: endedAt is the deletion time.
	p.DeletionTimestamp = ptrTo(metav1.NewTime(testNow.Add(-time.Second)))
	got = ComputePod(PodInputs{ID: gpuPodID, StatefulSet: &appsv1.StatefulSet{}, Pod: p}, testNow)
	require.Equal(t, api.PodStopping, got.Phase)
	require.Equal(t, testNow.Add(-time.Second), *got.EndedAt)

	// Terminated container: endedAt is finishedAt.
	done := corev1.ContainerStatus{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 0, Reason: "Completed", FinishedAt: metav1.NewTime(testNow.Add(-time.Minute))}}}
	got = ComputePod(PodInputs{ID: gpuPodID, DesiredReplicas: 1, StatefulSet: &appsv1.StatefulSet{}, Pod: gpuPod(time.Hour, done)}, testNow)
	require.Equal(t, testNow.Add(-time.Minute), *got.EndedAt)
	require.Equal(t, "Completed", got.LastTermination)

	// Long messages are one line of at most 300 characters.
	long := waiting("InvalidImageName", strings.Repeat("x\n", 400), 0)
	got = ComputePod(PodInputs{ID: gpuPodID, DesiredReplicas: 1, StatefulSet: &appsv1.StatefulSet{}, Pod: gpuPod(0, long)}, testNow)
	require.LessOrEqual(t, len([]rune(got.Message)), MaxMessageLen)
	require.NotContains(t, got.Message, "\n")
}

func TestNeedsPVCEvents(t *testing.T) {
	sts := &appsv1.StatefulSet{}
	unsched := unschedulablePod(gpuPodID+"-0", time.Minute)
	require.True(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: pendingPVC("")}, testNow))
	require.True(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, StatefulSet: sts, PVC: pendingPVC("")}, testNow))
	require.True(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(3 * time.Minute), PVC: pendingPVC("")}, testNow))
	require.False(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: gpuPod(time.Minute), PVC: pendingPVC("")}, testNow))
	require.False(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 0, StatefulSet: sts, PVC: pendingPVC("")}, testNow))
	require.False(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, PVC: pendingPVC("")}, testNow))
	bound := pendingPVC("")
	bound.Status.Phase = corev1.ClaimBound
	require.False(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched, PVC: bound}, testNow))
	require.False(t, NeedsPVCEvents(PodInputs{DesiredReplicas: 1, StatefulSet: sts, Pod: &unsched}, testNow))
}
