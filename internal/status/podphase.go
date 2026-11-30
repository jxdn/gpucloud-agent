package status

import (
	"fmt"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// GPU pod phase tuning (spec 13 §4.4).
const (
	// PullFailAfter is how long an image pull may keep failing, from
	// PodScheduled, before the pod is Failed: images are 5-15 GB and
	// transient pull timeouts happen.
	PullFailAfter = 10 * time.Minute
	// DiskWaitAfter is how long a scheduled pod may wait for its PVC to bind
	// before the disk is named as the reason.
	DiskWaitAfter = 2 * time.Minute
	// AnnotationSelectedNode is set on a PVC by the scheduler when the volume
	// is bound to a node (WaitForFirstConsumer, node-local storage).
	AnnotationSelectedNode = "volume.kubernetes.io/selected-node"
)

// reasonWaitForFirstConsumer is the PVC event of a volume that binds only
// once its pod is scheduled: waiting, not a disk problem.
// reasonWaitForPodScheduled is the same wait as some provisioners report it
// (local-path): the pod isn't scheduled yet, so it's not the disk either.
const (
	reasonWaitForFirstConsumer = "WaitForFirstConsumer"
	reasonWaitForPodScheduled  = "WaitForPodScheduled"
)

// PodInputs is what ComputePod looks at for one GPU pod (spec 13 §4.4).
type PodInputs struct {
	ID              string
	DesiredReplicas int32                         // from the applied StatefulSet: 1 running, 0 stopped
	StatefulSet     *appsv1.StatefulSet           // the live one; nil if not found
	Pod             *corev1.Pod                   // the Kubernetes pod <podId>-0; nil if not found
	PVC             *corev1.PersistentVolumeClaim // <podId>-data; nil if not found
	PVCEvents       []corev1.Event                // the PVC's events, fetched only when NeedsPVCEvents
}

// ComputePod returns the status of one GPU pod at time now. It applies the
// rules of spec 13 §4.4 in order; the first match wins:
//
//  1. desired replicas 0, no pod: Stopped
//  2. desired replicas 0, pod exists: Stopping
//  3. no StatefulSet: Pending, "creating"
//  4. PVC Pending, the pod unscheduled (or scheduled over 2 min ago), and
//     the latest PVC event isn't WaitForFirstConsumer: Pending, "waiting
//     for disk: <event>"; scheduled over 2 min ago with no events left:
//     Pending, "waiting for disk (PVC still Pending)"
//  5. PodScheduled=False, Unschedulable: Pending, "waiting for a free GPU:
//     <message>", naming the disk's node if the PVC has one
//  6. a container waiting InvalidImageName or CreateContainerConfigError: Failed
//  7. a container waiting ErrImagePull or ImagePullBackOff over 10 min after
//     PodScheduled: Failed
//  8. the same, sooner: Pulling, "retrying: <message>"
//  9. a container waiting ContainerCreating or PodInitializing: Pulling,
//     "pulling image or starting (<N>m)"
//  10. a container in CrashLoopBackOff with at least 3 restarts: Failed
//  11. a container running: Running
//  12. otherwise Pending, with the pod's first notable state
//
// Messages are one line of at most 300 characters. ComputePod is pure: it
// reads only its arguments.
func ComputePod(in PodInputs, now time.Time) api.PodStatus {
	st := api.PodStatus{ID: in.ID}
	p := in.Pod
	var scheduledAt *time.Time
	if p != nil {
		st.Node, st.UID = p.Spec.NodeName, string(p.UID)
		scheduledAt = podScheduledAt(p)
		st.ScheduledAt = scheduledAt
		st.RunningAt, st.EndedAt = runningAt(p), endedAt(p)
		st.Restarts, st.LastTermination = restarts(p)
	}
	phase, msg := podPhase(in, scheduledAt, now)
	st.Phase, st.Message = phase, truncate(msg)
	return st
}

func podPhase(in PodInputs, scheduledAt *time.Time, now time.Time) (api.PodPhase, string) {
	p := in.Pod
	switch {
	case in.DesiredReplicas == 0 && p == nil:
		return api.PodStopped, ""
	case in.DesiredReplicas == 0:
		return api.PodStopping, ""
	case in.StatefulSet == nil:
		return api.PodPending, "creating"
	}
	if diskWait(in, scheduledAt, now) {
		ev := latestEvent(in.PVCEvents)
		switch {
		case ev != nil && ev.Reason != reasonWaitForFirstConsumer && ev.Reason != reasonWaitForPodScheduled:
			return api.PodPending, "waiting for disk: " + diskEventMessage(in.PVCEvents, ev)
		case ev == nil && scheduledAt != nil:
			// Scheduled over 2 minutes ago and the events have expired:
			// still the disk, not the image.
			return api.PodPending, "waiting for disk (PVC still Pending)"
		}
	}
	if p == nil {
		return api.PodPending, "creating pod"
	}
	if c := unschedulable(p); c != nil {
		msg := "waiting for a free GPU: " + c.Message
		if in.PVC != nil {
			if n := in.PVC.Annotations[AnnotationSelectedNode]; n != "" {
				msg += " (disk lives on node " + n + ")"
			}
		}
		return api.PodPending, msg
	}
	statuses := containerStatuses(p)
	for _, cs := range statuses {
		if w := cs.State.Waiting; w != nil && (w.Reason == "InvalidImageName" || w.Reason == "CreateContainerConfigError") {
			return api.PodFailed, joinMsg(w.Reason, w.Message)
		}
	}
	for _, cs := range statuses {
		if w := cs.State.Waiting; w != nil && (w.Reason == "ErrImagePull" || w.Reason == "ImagePullBackOff") {
			if scheduledAt != nil && now.Sub(*scheduledAt) > PullFailAfter {
				return api.PodFailed, joinMsg(w.Reason, w.Message)
			}
			return api.PodPulling, joinMsg("retrying", w.Message)
		}
	}
	for _, cs := range statuses {
		if w := cs.State.Waiting; w != nil && (w.Reason == "ContainerCreating" || w.Reason == "PodInitializing") {
			mins := 0
			if scheduledAt != nil && now.After(*scheduledAt) {
				mins = int(now.Sub(*scheduledAt) / time.Minute)
			}
			return api.PodPulling, fmt.Sprintf("pulling image or starting (%dm)", mins)
		}
	}
	for _, cs := range statuses {
		if w := cs.State.Waiting; w != nil && w.Reason == "CrashLoopBackOff" && cs.RestartCount >= CrashLoopRestarts {
			return api.PodFailed, "CrashLoopBackOff: " + termination(cs.LastTerminationState.Terminated, cs.RestartCount) +
				" (the GPU is still held: stop the pod to free it)"
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Running != nil {
			return api.PodRunning, ""
		}
	}
	return api.PodPending, podNote(p)
}

// NeedsPVCEvents reports whether ComputePod would look at the PVC's events
// (rule 4), so the collector fetches them only then: the earlier rules don't
// match, the PVC is Pending, and the pod isn't scheduled or was scheduled
// more than 2 minutes ago.
func NeedsPVCEvents(in PodInputs, now time.Time) bool {
	if in.DesiredReplicas == 0 || in.StatefulSet == nil {
		return false
	}
	var scheduledAt *time.Time
	if in.Pod != nil {
		scheduledAt = podScheduledAt(in.Pod)
	}
	return diskWait(in, scheduledAt, now)
}

// diskWait is rule 4 without the event: a Pending PVC with the pod
// unscheduled, or scheduled more than DiskWaitAfter ago.
func diskWait(in PodInputs, scheduledAt *time.Time, now time.Time) bool {
	if in.PVC == nil || in.PVC.Status.Phase != corev1.ClaimPending {
		return false
	}
	return scheduledAt == nil || now.Sub(*scheduledAt) > DiskWaitAfter
}

// latestEvent returns the most recent event, or nil.
func latestEvent(events []corev1.Event) *corev1.Event {
	var out *corev1.Event
	for i := range events {
		if out == nil || !eventTime(&events[i]).Before(eventTime(out)) {
			out = &events[i]
		}
	}
	return out
}

// diskEventMessage is the latest Warning event's message, else latest's.
func diskEventMessage(events []corev1.Event, latest *corev1.Event) string {
	var warn []corev1.Event
	for _, e := range events {
		if e.Type == corev1.EventTypeWarning {
			warn = append(warn, e)
		}
	}
	if w := latestEvent(warn); w != nil {
		return w.Message
	}
	return latest.Message
}

// eventTime is when an event last happened.
func eventTime(e *corev1.Event) time.Time {
	switch {
	case !e.LastTimestamp.IsZero():
		return e.LastTimestamp.Time
	case !e.EventTime.IsZero():
		return e.EventTime.Time
	case !e.FirstTimestamp.IsZero():
		return e.FirstTimestamp.Time
	}
	return e.CreationTimestamp.Time
}

// podScheduledAt is the PodScheduled=True condition's lastTransitionTime.
func podScheduledAt(p *corev1.Pod) *time.Time {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue && !c.LastTransitionTime.IsZero() {
			return utc(c.LastTransitionTime)
		}
	}
	return nil
}

// runningAt is the first running app container's startedAt.
func runningAt(p *corev1.Pod) *time.Time {
	for _, cs := range p.Status.ContainerStatuses {
		if r := cs.State.Running; r != nil && !r.StartedAt.IsZero() {
			return utc(r.StartedAt)
		}
	}
	return nil
}

// endedAt is the pod's deletionTimestamp, else a terminated app container's
// finishedAt.
func endedAt(p *corev1.Pod) *time.Time {
	if p.DeletionTimestamp != nil {
		return utc(*p.DeletionTimestamp)
	}
	for _, cs := range p.Status.ContainerStatuses {
		if t := cs.State.Terminated; t != nil && !t.FinishedAt.IsZero() {
			return utc(t.FinishedAt)
		}
	}
	return nil
}

// restarts sums the app containers' restart counts and describes the most
// recent termination ("OOMKilled", "exit code 1").
func restarts(p *corev1.Pod) (int, string) {
	n, last := 0, ""
	for _, cs := range p.Status.ContainerStatuses {
		n += int(cs.RestartCount)
		if last != "" {
			continue
		}
		if t := cs.State.Terminated; t != nil {
			last = termination(t, cs.RestartCount)
		} else if t := cs.LastTerminationState.Terminated; t != nil {
			last = termination(t, cs.RestartCount)
		}
	}
	return n, last
}

// termination says why a container stopped: the reason, else the exit code.
func termination(t *corev1.ContainerStateTerminated, restarts int32) string {
	switch {
	case t == nil:
		return fmt.Sprintf("restarted %d times", restarts)
	case t.Reason != "" && t.Reason != "Error":
		return t.Reason
	default:
		return fmt.Sprintf("exit code %d", t.ExitCode)
	}
}

func utc(t metav1.Time) *time.Time {
	u := t.UTC()
	return &u
}
