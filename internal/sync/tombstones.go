package sync

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Tombstones (spec 13 §3.2, §4.2): PVCs and Namespaces are never pruned by
// absence; the hub names them in deletePVCs and deleteNamespaces until the
// agent's status shows them gone. Each is idempotent, and waiting (a
// StatefulSet still to go, a PVC left in a namespace) is not an error:
// lastApplied moves on and the next cycle tries again.

// stepKind is what to do for one tombstone this cycle.
type stepKind int

const (
	stepDone            stepKind = iota // nothing left to do
	stepSkip                            // not ours to delete; logged, not retried as an error
	stepWait                            // try again next cycle
	stepDeleteSTS                       // delete the pod's StatefulSets first
	stepDeletePVC                       // delete the PVC
	stepDeleteNamespace                 // delete the namespace
)

type step struct {
	kind   stepKind
	names  []string // stepDeleteSTS: the StatefulSets
	reason string   // stepSkip, stepWait
}

// pvcTombstone is what the cluster shows for one deletePVCs entry.
type pvcTombstone struct {
	found    bool
	deleting bool     // the PVC has a deletionTimestamp
	managed  bool     // labelled hub.local/managed=true
	podID    string   // its hub.local/pod-id
	sts      []string // managed StatefulSets with that pod ID, not being deleted
	stsGoing bool     // some managed StatefulSet with that pod ID is being deleted
}

// plan decides the next step for a PVC tombstone: the StatefulSet goes
// first, so the PVC is never deleted under a running pod.
func (t pvcTombstone) plan() step {
	switch {
	case !t.found || t.deleting:
		return step{kind: stepDone}
	case !t.managed || !ids.IsPodID(t.podID):
		return step{kind: stepSkip, reason: "the PVC is not a managed pod disk"}
	case len(t.sts) > 0:
		names := append([]string(nil), t.sts...)
		sort.Strings(names)
		return step{kind: stepDeleteSTS, names: names}
	case t.stsGoing:
		return step{kind: stepWait, reason: "the pod's StatefulSet is still being deleted"}
	}
	return step{kind: stepDeletePVC}
}

// nsTombstone is what the cluster shows for one deleteNamespaces entry.
type nsTombstone struct {
	name     string
	found    bool
	deleting bool
	managed  bool
	pvcs     int // PVCs of any kind still in the namespace
}

// plan decides the next step for a namespace tombstone: only a managed pods
// namespace with no PVC left is deleted.
func (t nsTombstone) plan() step {
	switch {
	case !ids.IsPodNamespace(t.name):
		return step{kind: stepSkip, reason: "not a pods namespace"}
	case !t.found || t.deleting:
		return step{kind: stepDone}
	case !t.managed:
		return step{kind: stepSkip, reason: "the namespace is not labelled " + managedSelector}
	case t.pvcs > 0:
		return step{kind: stepWait, reason: fmt.Sprintf("%d PVC(s) left in the namespace", t.pvcs)}
	}
	return step{kind: stepDeleteNamespace}
}

// tombstones works through the PVC tombstones, then the namespace ones.
func (a *Applier) tombstones(ctx context.Context, pvcs []api.ObjectRef, namespaces []string) []error {
	var errs []error
	for _, ref := range pvcs {
		if err := a.pvcTombstone(ctx, ref); err != nil {
			errs = append(errs, fmt.Errorf("tombstone PVC %s/%s: %w", ref.Namespace, ref.Name, err))
		}
	}
	for _, n := range namespaces {
		if err := a.nsTombstone(ctx, n); err != nil {
			errs = append(errs, fmt.Errorf("tombstone namespace %s: %w", n, err))
		}
	}
	return errs
}

func (a *Applier) pvcTombstone(ctx context.Context, ref api.ObjectRef) error {
	if ref.Namespace != a.namespace && !ids.IsPodNamespace(ref.Namespace) {
		return fmt.Errorf("namespace %q may not be managed", ref.Namespace)
	}
	var t pvcTombstone
	pvc, err := a.resource("PersistentVolumeClaim", ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return err
	default:
		t.found, t.deleting = true, pvc.GetDeletionTimestamp() != nil
		t.managed, t.podID = pvc.GetLabels()[LabelManaged] == "true", pvc.GetLabels()[LabelPodID]
	}
	if t.found && !t.deleting && t.managed && ids.IsPodID(t.podID) {
		err := a.list(ctx, "StatefulSet", ref.Namespace, managedSelector+","+LabelPodID+"="+t.podID, func(s *unstructured.Unstructured) {
			if s.GetNamespace() != ref.Namespace || s.GetLabels()[LabelPodID] != t.podID {
				return
			}
			if s.GetDeletionTimestamp() != nil {
				t.stsGoing = true
				return
			}
			t.sts = append(t.sts, s.GetName())
		})
		if err != nil {
			return err
		}
	}
	return a.do(ctx, t.plan(), "PersistentVolumeClaim", ref.Namespace, ref.Name)
}

func (a *Applier) nsTombstone(ctx context.Context, name string) error {
	t := nsTombstone{name: name}
	if ids.IsPodNamespace(name) {
		ns, err := a.resource("Namespace", "").Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return err
		default:
			t.found, t.deleting, t.managed = true, terminating(ns), ns.GetLabels()[LabelManaged] == "true"
		}
		if t.found && !t.deleting && t.managed {
			list, err := a.resource("PersistentVolumeClaim", name).List(ctx, metav1.ListOptions{Limit: 1})
			if err != nil {
				return fmt.Errorf("list PVCs: %w", err)
			}
			t.pvcs = len(list.Items)
			if t.pvcs == 0 && list.GetContinue() != "" {
				t.pvcs = 1 // defensive: a page with more to come
			}
		}
	}
	return a.do(ctx, t.plan(), "Namespace", "", name)
}

// do carries out one tombstone step on kind namespace/name.
func (a *Applier) do(ctx context.Context, s step, kind, namespace, name string) error {
	attrs := []any{slog.String("kind", kind), slog.String("namespace", namespace), slog.String("name", name)}
	policy := metav1.DeletePropagationBackground
	opts := metav1.DeleteOptions{PropagationPolicy: &policy}
	var err error
	switch s.kind {
	case stepDone:
		return nil
	case stepSkip:
		a.log.Warn("tombstone skipped", append(attrs, slog.String("reason", s.reason))...)
		return nil
	case stepWait:
		a.log.Info("tombstone waiting", append(attrs, slog.String("reason", s.reason))...)
		return nil
	case stepDeleteSTS:
		for _, n := range s.names {
			if err := a.resource("StatefulSet", namespace).Delete(ctx, n, opts); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete StatefulSet %s first: %w", n, err)
			}
			a.log.Info("tombstone: deleted the pod's StatefulSet first; the PVC goes next cycle", append(attrs, slog.String("statefulset", n))...)
		}
		return nil
	case stepDeletePVC, stepDeleteNamespace:
		err = a.resource(kind, namespace).Delete(ctx, name, opts)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	a.log.Info("tombstone deleted", attrs...)
	return nil
}
