package status

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

// Phase computation tuning (spec 09 §9.6).
const (
	// MaxMessageLen is how many characters of an endpoint message are kept.
	MaxMessageLen = 300
	// CrashLoopRestarts is the restart count from which CrashLoopBackOff is Failed.
	CrashLoopRestarts = 3
	// UnschedulableGrace is how long a pod may stay Unschedulable before the
	// endpoint is Failed: the cluster autoscaler or a finishing pod may still
	// make room.
	UnschedulableGrace = 2 * time.Minute
)

// fatalWaitingReasons are container waiting reasons that won't fix themselves.
var fatalWaitingReasons = map[string]bool{
	"ImagePullBackOff":           true,
	"ErrImagePull":               true,
	"InvalidImageName":           true,
	"CreateContainerConfigError": true,
}

// Compute returns the status of endpoint id from its Deployment (nil if it
// doesn't exist) and the pods matching its selector, at time now. It applies
// the rules of spec 09 §9.6 in order; the first match wins:
//
//  1. no Deployment: Deploying, "creating deployment"
//  2. a container waiting with ImagePullBackOff, ErrImagePull,
//     InvalidImageName or CreateContainerConfigError: Failed
//  3. a container in CrashLoopBackOff with at least 3 restarts: Failed
//  4. a pod Unschedulable for more than 2 minutes: Failed
//  5. readyReplicas >= spec.replicas > 0: Ready
//  6. otherwise Deploying, "<ready>/<replicas> ready" and the first pod's
//     notable state
//
// Pods being deleted are ignored: they belong to a rollout that is going
// away. Compute is pure: it reads only its arguments.
func Compute(id string, dep *appsv1.Deployment, pods []corev1.Pod, now time.Time) api.EndpointStatus {
	st := api.EndpointStatus{ID: id}
	if dep == nil {
		st.Phase, st.Message = api.PhaseDeploying, "creating deployment"
		return st
	}
	st.Replicas = 1 // the API server's default for a nil spec.replicas
	if dep.Spec.Replicas != nil {
		st.Replicas = int(*dep.Spec.Replicas)
	}
	st.ReadyReplicas = int(dep.Status.ReadyReplicas)

	live := livePods(pods)
	if msg, failed := failure(live, now); failed {
		st.Phase, st.Message = api.PhaseFailed, truncate(msg)
		return st
	}
	if st.Replicas > 0 && st.ReadyReplicas >= st.Replicas {
		st.Phase = api.PhaseReady
		return st
	}
	msg := fmt.Sprintf("%d/%d ready", st.ReadyReplicas, st.Replicas)
	if note := firstNote(live); note != "" {
		msg += ": " + note
	}
	st.Phase, st.Message = api.PhaseDeploying, truncate(msg)
	return st
}

// livePods returns the pods not being deleted, sorted by name so that "the
// first pod" doesn't depend on list order.
func livePods(pods []corev1.Pod) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, len(pods))
	for i := range pods {
		if pods[i].DeletionTimestamp == nil {
			out = append(out, &pods[i])
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// failure applies rules 2 to 4, each across all pods before the next.
func failure(pods []*corev1.Pod, now time.Time) (string, bool) {
	for _, p := range pods {
		for _, cs := range containerStatuses(p) {
			if w := cs.State.Waiting; w != nil && fatalWaitingReasons[w.Reason] {
				return joinMsg(w.Reason, w.Message), true
			}
		}
	}
	for _, p := range pods {
		for _, cs := range containerStatuses(p) {
			if w := cs.State.Waiting; w != nil && w.Reason == "CrashLoopBackOff" && cs.RestartCount >= CrashLoopRestarts {
				return joinMsg("CrashLoopBackOff", lastTermination(cs.LastTerminationState.Terminated, cs.RestartCount)), true
			}
		}
	}
	for _, p := range pods {
		if c := unschedulable(p); c != nil && now.Sub(c.LastTransitionTime.Time) > UnschedulableGrace {
			return joinMsg("Unschedulable", c.Message), true
		}
	}
	return "", false
}

// containerStatuses returns the init container statuses, then the others.
func containerStatuses(p *corev1.Pod) []corev1.ContainerStatus {
	out := make([]corev1.ContainerStatus, 0, len(p.Status.InitContainerStatuses)+len(p.Status.ContainerStatuses))
	out = append(out, p.Status.InitContainerStatuses...)
	return append(out, p.Status.ContainerStatuses...)
}

// joinMsg returns "reason: detail", or reason alone when there is no detail.
func joinMsg(reason, detail string) string {
	if strings.TrimSpace(detail) == "" {
		return reason
	}
	return reason + ": " + detail
}

// lastTermination describes why a container stopped: t is its terminated
// state, nil if unknown.
func lastTermination(t *corev1.ContainerStateTerminated, restarts int32) string {
	switch {
	case t == nil:
		return fmt.Sprintf("restarted %d times", restarts)
	case t.Reason == "":
		return fmt.Sprintf("exit code %d", t.ExitCode)
	default:
		return fmt.Sprintf("%s (exit code %d)", t.Reason, t.ExitCode)
	}
}

// unschedulable returns the pod's PodScheduled=False condition with reason
// Unschedulable, or nil.
func unschedulable(p *corev1.Pod) *corev1.PodCondition {
	for i := range p.Status.Conditions {
		c := &p.Status.Conditions[i]
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
			return c
		}
	}
	return nil
}

// firstNote returns the notable state of the first pod that has one.
func firstNote(pods []*corev1.Pod) string {
	if len(pods) == 0 {
		return "no pods yet"
	}
	for _, p := range pods {
		if n := podNote(p); n != "" {
			return n
		}
	}
	return ""
}

// podNote says, in a few words, what a pod that isn't ready is waiting for.
// A ready pod has nothing to say.
func podNote(p *corev1.Pod) string {
	if unschedulable(p) != nil {
		return "waiting to be scheduled"
	}
	if p.Spec.NodeName == "" && len(p.Status.ContainerStatuses) == 0 {
		return "waiting to be scheduled"
	}
	for _, cs := range p.Status.InitContainerStatuses {
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0 {
			continue // done
		}
		return "initializing"
	}
	if len(p.Status.ContainerStatuses) == 0 {
		return "creating container"
	}
	for _, cs := range p.Status.ContainerStatuses {
		if n := containerNote(cs); n != "" {
			return n
		}
	}
	return ""
}

// containerNote describes a container that isn't ready yet.
func containerNote(cs corev1.ContainerStatus) string {
	switch {
	case cs.State.Waiting != nil:
		switch r := cs.State.Waiting.Reason; r {
		case "ContainerCreating", "":
			return "pulling image"
		case "PodInitializing":
			return "initializing"
		case "CrashLoopBackOff":
			return fmt.Sprintf("restarting (CrashLoopBackOff, %d restarts)", cs.RestartCount)
		default:
			return "waiting (" + r + ")"
		}
	case cs.State.Terminated != nil:
		return "container exited (" + lastTermination(cs.State.Terminated, cs.RestartCount) + ")"
	case cs.Ready:
		return ""
	case cs.Started == nil || !*cs.Started:
		return "starting (startup probe)"
	default:
		return "not ready (readiness probe)"
	}
}

// truncate puts s on one line (runs of white space, newlines included,
// become one space) and keeps at most MaxMessageLen characters.
func truncate(s string) string {
	s = strings.Join(strings.Fields(strings.ToValidUTF8(s, "\uFFFD")), " ")
	r := []rune(s)
	if len(r) <= MaxMessageLen {
		return s
	}
	return strings.TrimSpace(string(r[:MaxMessageLen]))
}
