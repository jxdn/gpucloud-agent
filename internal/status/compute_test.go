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

const testEP = "ep-k3jax2m4pq"

var testNow = time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)

// deployment is endpoint testEP's Deployment with these replicas (nil =
// unset) and ready replicas.
func deployment(replicas *int32, ready int32) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "inf-qwen", Namespace: testNS},
		Spec:       appsv1.DeploymentSpec{Replicas: replicas},
		Status:     appsv1.DeploymentStatus{ReadyReplicas: ready},
	}
}

// pod returns a scheduled pod with one container in state cs.
func pod(name string, cs ...corev1.ContainerStatus) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{
			Conditions:        []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}},
			ContainerStatuses: cs,
		},
	}
}

func waiting(reason, msg string, restarts int32) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:         "server",
		State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: msg}},
		RestartCount: restarts,
	}
}

func crashLoop(restarts int32, last *corev1.ContainerStateTerminated) corev1.ContainerStatus {
	cs := waiting("CrashLoopBackOff", "back-off 5m0s restarting failed container", restarts)
	cs.LastTerminationState.Terminated = last
	return cs
}

func running(started, ready bool) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:    "server",
		State:   corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		Started: ptrTo(started),
		Ready:   ready,
	}
}

// unschedulablePod has been Unschedulable since `since` before testNow.
func unschedulablePod(name string, since time.Duration) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
				Message:            "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.",
				LastTransitionTime: metav1.NewTime(testNow.Add(-since)),
			}},
		},
	}
}

func deleting(p corev1.Pod) corev1.Pod {
	p.DeletionTimestamp = ptrTo(metav1.NewTime(testNow))
	return p
}

// TestCompute covers every row of spec 09 §9.6, in order, plus the
// precedence between rows and the Deploying notes.
func TestCompute(t *testing.T) {
	one := ptrTo[int32](1)
	two := ptrTo[int32](2)
	long := strings.Repeat("x", 400)

	tests := []struct {
		name  string
		dep   *appsv1.Deployment
		pods  []corev1.Pod
		phase api.EndpointPhase
		msg   string
		reps  int // replicas, readyReplicas
		ready int
	}{
		// Row 1: Deployment not found.
		{name: "row 1: no deployment", dep: nil, phase: api.PhaseDeploying, msg: "creating deployment"},
		{name: "row 1: no deployment, stray pods ignored", dep: nil,
			pods: []corev1.Pod{pod("p", waiting("ImagePullBackOff", "nope", 0))}, phase: api.PhaseDeploying, msg: "creating deployment"},

		// Row 2: fatal waiting reasons.
		{name: "row 2: ImagePullBackOff", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("ImagePullBackOff", `Back-off pulling image "vllm/vllm-openai:v0"`, 0))},
			phase: api.PhaseFailed, msg: `ImagePullBackOff: Back-off pulling image "vllm/vllm-openai:v0"`, reps: 1},
		{name: "row 2: ErrImagePull", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("ErrImagePull", "manifest unknown", 0))},
			phase: api.PhaseFailed, msg: "ErrImagePull: manifest unknown", reps: 1},
		{name: "row 2: InvalidImageName", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("InvalidImageName", `couldn't parse image name "UPPER"`, 0))},
			phase: api.PhaseFailed, msg: `InvalidImageName: couldn't parse image name "UPPER"`, reps: 1},
		{name: "row 2: CreateContainerConfigError", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("CreateContainerConfigError", `secret "hf" not found`, 0))},
			phase: api.PhaseFailed, msg: `CreateContainerConfigError: secret "hf" not found`, reps: 1},
		{name: "row 2: no waiting message", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("ErrImagePull", "", 0))},
			phase: api.PhaseFailed, msg: "ErrImagePull", reps: 1},
		{name: "row 2: init container", dep: deployment(one, 0),
			pods: []corev1.Pod{func() corev1.Pod {
				p := pod("p", waiting("PodInitializing", "", 0))
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{waiting("ImagePullBackOff", "init image", 0)}
				return p
			}()},
			phase: api.PhaseFailed, msg: "ImagePullBackOff: init image", reps: 1},
		{name: "row 2: message cut to 300 characters", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("ErrImagePull", long, 0))},
			phase: api.PhaseFailed, msg: ("ErrImagePull: " + long)[:MaxMessageLen], reps: 1},
		{name: "row 2: second pod", dep: deployment(two, 1),
			pods:  []corev1.Pod{pod("a", running(true, true)), pod("b", waiting("ImagePullBackOff", "gone", 0))},
			phase: api.PhaseFailed, msg: "ImagePullBackOff: gone", reps: 2, ready: 1},
		{name: "row 2 beats row 3", dep: deployment(two, 0),
			pods:  []corev1.Pod{pod("a", crashLoop(5, nil)), pod("b", waiting("ErrImagePull", "nope", 0))},
			phase: api.PhaseFailed, msg: "ErrImagePull: nope", reps: 2},
		{name: "row 2 even when ready replicas suffice", dep: deployment(one, 1),
			pods:  []corev1.Pod{pod("a", running(true, true)), pod("b", waiting("ImagePullBackOff", "new rollout", 0))},
			phase: api.PhaseFailed, msg: "ImagePullBackOff: new rollout", reps: 1, ready: 1},
		{name: "row 2: terminating pod ignored", dep: deployment(one, 1),
			pods:  []corev1.Pod{deleting(pod("old", waiting("ImagePullBackOff", "old", 0))), pod("new", running(true, true))},
			phase: api.PhaseReady, reps: 1, ready: 1},

		// Row 3: CrashLoopBackOff with 3+ restarts.
		{name: "row 3: crash loop, reason and exit code", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", crashLoop(3, &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1}))},
			phase: api.PhaseFailed, msg: "CrashLoopBackOff: Error (exit code 1)", reps: 1},
		{name: "row 3: crash loop, OOMKilled", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", crashLoop(7, &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137}))},
			phase: api.PhaseFailed, msg: "CrashLoopBackOff: OOMKilled (exit code 137)", reps: 1},
		{name: "row 3: crash loop, exit code only", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", crashLoop(4, &corev1.ContainerStateTerminated{ExitCode: 2}))},
			phase: api.PhaseFailed, msg: "CrashLoopBackOff: exit code 2", reps: 1},
		{name: "row 3: crash loop, no last state", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", crashLoop(3, nil))},
			phase: api.PhaseFailed, msg: "CrashLoopBackOff: restarted 3 times", reps: 1},
		{name: "row 3: two restarts is still Deploying", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", crashLoop(2, &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1}))},
			phase: api.PhaseDeploying, msg: "0/1 ready: restarting (CrashLoopBackOff, 2 restarts)", reps: 1},
		{name: "row 3 beats row 4", dep: deployment(two, 0),
			pods:  []corev1.Pod{unschedulablePod("a", time.Hour), pod("b", crashLoop(3, nil))},
			phase: api.PhaseFailed, msg: "CrashLoopBackOff: restarted 3 times", reps: 2},

		// Row 4: Unschedulable for more than 2 minutes.
		{name: "row 4: unschedulable for 3 minutes", dep: deployment(one, 0),
			pods:  []corev1.Pod{unschedulablePod("p", 3*time.Minute)},
			phase: api.PhaseFailed, msg: "Unschedulable: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu.", reps: 1},
		{name: "row 4: unschedulable for 1 minute is still Deploying", dep: deployment(one, 0),
			pods:  []corev1.Pod{unschedulablePod("p", time.Minute)},
			phase: api.PhaseDeploying, msg: "0/1 ready: waiting to be scheduled", reps: 1},
		{name: "row 4: exactly 2 minutes is still Deploying", dep: deployment(one, 0),
			pods:  []corev1.Pod{unschedulablePod("p", UnschedulableGrace)},
			phase: api.PhaseDeploying, msg: "0/1 ready: waiting to be scheduled", reps: 1},
		{name: "row 4 beats row 5", dep: deployment(one, 1),
			pods:  []corev1.Pod{pod("a", running(true, true)), unschedulablePod("b", 10*time.Minute)},
			phase: api.PhaseFailed, msg: "Unschedulable: 0/1 nodes are available: 1 Insufficient nvidia.com/gpu.", reps: 1, ready: 1},
		{name: "row 4: other scheduling reason ignored", dep: deployment(one, 0),
			pods: []corev1.Pod{func() corev1.Pod {
				p := unschedulablePod("p", time.Hour)
				p.Status.Conditions[0].Reason = "SchedulingGated"
				return p
			}()},
			phase: api.PhaseDeploying, msg: "0/1 ready: waiting to be scheduled", reps: 1},

		// Row 5: ready.
		{name: "row 5: one of one ready", dep: deployment(one, 1),
			pods: []corev1.Pod{pod("p", running(true, true))}, phase: api.PhaseReady, reps: 1, ready: 1},
		{name: "row 5: two of two ready", dep: deployment(two, 2),
			pods: []corev1.Pod{pod("a", running(true, true)), pod("b", running(true, true))}, phase: api.PhaseReady, reps: 2, ready: 2},
		{name: "row 5: more ready than wanted (scale down)", dep: deployment(one, 2), phase: api.PhaseReady, reps: 1, ready: 2},
		{name: "row 5: replicas unset means 1", dep: deployment(nil, 1), phase: api.PhaseReady, reps: 1, ready: 1},
		{name: "row 5: zero replicas is never Ready", dep: deployment(ptrTo[int32](0), 0), phase: api.PhaseDeploying, msg: "0/0 ready: no pods yet"},

		// Row 6: otherwise Deploying with a note.
		{name: "row 6: no pods yet", dep: deployment(one, 0), phase: api.PhaseDeploying, msg: "0/1 ready: no pods yet", reps: 1},
		{name: "row 6: pod not scheduled yet", dep: deployment(one, 0),
			pods:  []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Status: corev1.PodStatus{Phase: corev1.PodPending}}},
			phase: api.PhaseDeploying, msg: "0/1 ready: waiting to be scheduled", reps: 1},
		{name: "row 6: scheduled, no container status yet", dep: deployment(one, 0),
			pods: []corev1.Pod{pod("p")}, phase: api.PhaseDeploying, msg: "0/1 ready: creating container", reps: 1},
		{name: "row 6: pulling image", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("ContainerCreating", "", 0))},
			phase: api.PhaseDeploying, msg: "0/1 ready: pulling image", reps: 1},
		{name: "row 6: init containers running", dep: deployment(one, 0),
			pods: []corev1.Pod{func() corev1.Pod {
				p := pod("p", waiting("PodInitializing", "", 0))
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{running(true, false)}
				return p
			}()},
			phase: api.PhaseDeploying, msg: "0/1 ready: initializing", reps: 1},
		{name: "row 6: init done, main initializing", dep: deployment(one, 0),
			pods: []corev1.Pod{func() corev1.Pod {
				p := pod("p", waiting("PodInitializing", "", 0))
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}}}
				return p
			}()},
			phase: api.PhaseDeploying, msg: "0/1 ready: initializing", reps: 1},
		{name: "row 6: startup probe", dep: deployment(one, 0),
			pods: []corev1.Pod{pod("p", running(false, false))}, phase: api.PhaseDeploying, msg: "0/1 ready: starting (startup probe)", reps: 1},
		{name: "row 6: started unknown counts as starting", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", corev1.ContainerStatus{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})},
			phase: api.PhaseDeploying, msg: "0/1 ready: starting (startup probe)", reps: 1},
		{name: "row 6: readiness probe", dep: deployment(one, 0),
			pods: []corev1.Pod{pod("p", running(true, false))}, phase: api.PhaseDeploying, msg: "0/1 ready: not ready (readiness probe)", reps: 1},
		{name: "row 6: container exited", dep: deployment(one, 0),
			pods: []corev1.Pod{pod("p", corev1.ContainerStatus{State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1}}})},
			phase: api.PhaseDeploying, msg: "0/1 ready: container exited (Error (exit code 1))", reps: 1},
		{name: "row 6: other waiting reason", dep: deployment(one, 0),
			pods:  []corev1.Pod{pod("p", waiting("RunContainerError", "boom", 0))},
			phase: api.PhaseDeploying, msg: "0/1 ready: waiting (RunContainerError)", reps: 1},
		{name: "row 6: first pod with a note, by name", dep: deployment(two, 1),
			pods:  []corev1.Pod{pod("b", waiting("ContainerCreating", "", 0)), pod("a", running(true, true))},
			phase: api.PhaseDeploying, msg: "1/2 ready: pulling image", reps: 2, ready: 1},
		{name: "row 6: all pods ready but status lags", dep: deployment(one, 0),
			pods: []corev1.Pod{pod("p", running(true, true))}, phase: api.PhaseDeploying, msg: "0/1 ready", reps: 1},
		{name: "row 6: only terminating pods", dep: deployment(one, 0),
			pods:  []corev1.Pod{deleting(pod("old", running(true, true)))},
			phase: api.PhaseDeploying, msg: "0/1 ready: no pods yet", reps: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Compute(testEP, tt.dep, tt.pods, testNow)
			require.Equal(t, api.EndpointStatus{
				ID: testEP, Phase: tt.phase, Message: tt.msg, Replicas: tt.reps, ReadyReplicas: tt.ready,
			}, got)
			require.NoError(t, api.AgentStatus{Endpoints: []api.EndpointStatus{got}}.Validate(), "the hub must accept it")
		})
	}
}

func TestComputeDoesNotReorderInput(t *testing.T) {
	pods := []corev1.Pod{pod("b", running(true, true)), pod("a", running(true, true))}
	Compute(testEP, deployment(ptrTo[int32](2), 2), pods, testNow)
	require.Equal(t, "b", pods[0].Name)
}

func TestTruncate(t *testing.T) {
	require.Equal(t, "a b c", truncate("  a \n b\t\tc \n"))
	require.Equal(t, strings.Repeat("é", MaxMessageLen), truncate(strings.Repeat("é", MaxMessageLen+50)), "cuts characters, not bytes")
	require.Equal(t, "bad �", truncate("bad \xff"))
	require.Empty(t, truncate(""))
}

func ptrTo[T any](v T) *T { return &v }
