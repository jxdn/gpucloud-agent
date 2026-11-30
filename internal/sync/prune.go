package sync

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	"github.com/jxdn/gpucloud-api/ids"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// listPageSize bounds each list call while pruning.
const listPageSize = 500

// managedSelector selects the objects the hub rendered.
const managedSelector = LabelManaged + "=true"

// Kinds pruned by absence in each kind of namespace (spec 13 §4.2). PVCs and
// Namespaces are never pruned: they go only by tombstone.
var (
	pruneWorkloads = []string{"Deployment", "Service"}
	prunePods      = []string{"StatefulSet", "Service", "NetworkPolicy", "RoleBinding"}
)

// planPrune returns the existing objects that are not in desired, sorted by
// namespace, kind and name (spec 09 §9.5, spec 13 §4.2). Only prunable kinds
// are ever returned: a PVC or Namespace absent from desired is kept whatever
// existing holds, so a restored hub DB or a render bug can't delete a disk.
func planPrune(existing, desired []objRef) []objRef {
	want := make(map[objRef]bool, len(desired))
	for _, r := range desired {
		want[r] = true
	}
	var out []objRef
	seen := make(map[objRef]bool, len(existing))
	for _, r := range existing {
		if want[r] || seen[r] || !kinds[r.Kind].prune {
			continue
		}
		seen[r] = true
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Namespace != out[j].Namespace {
			return out[i].Namespace < out[j].Namespace
		}
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// prune deletes the managed objects that are not in desired: Deployments
// and Services in the workloads namespace and, when the hub manages pods
// namespaces, StatefulSets, Services, NetworkPolicies and RoleBindings in
// every managed hub-u-* namespace that exists (including ones that left the
// desired state). Only objects labelled hub.local/managed=true are listed,
// so objects the hub did not create are never touched. A failed list stops
// the prune; a failed delete doesn't stop the others.
func (a *Applier) prune(ctx context.Context, desired []objRef, pods bool) error {
	existing, err := a.listManaged(ctx, a.namespace, pruneWorkloads)
	if err != nil {
		return err
	}
	if pods {
		namespaces, err := a.podNamespaces(ctx)
		if err != nil {
			return err
		}
		for _, n := range namespaces {
			refs, err := a.listManaged(ctx, n, prunePods)
			if err != nil {
				return err
			}
			existing = append(existing, refs...)
		}
	}
	var errs []error
	policy := metav1.DeletePropagationBackground
	for _, ref := range planPrune(existing, desired) {
		err := a.resource(ref.Kind, ref.Namespace).Delete(ctx, ref.Name, metav1.DeleteOptions{PropagationPolicy: &policy})
		switch {
		case err == nil:
			a.log.Info("pruned", slog.String("kind", ref.Kind), slog.String("namespace", ref.Namespace), slog.String("name", ref.Name))
		case apierrors.IsNotFound(err): // already gone
		default:
			errs = append(errs, fmt.Errorf("prune %s: %w", ref, err))
		}
	}
	return errors.Join(errs...)
}

// podNamespaces lists the namespaces labelled hub.local/managed=true that
// are pods namespaces, Terminating ones included, sorted.
func (a *Applier) podNamespaces(ctx context.Context) ([]string, error) {
	var out []string
	err := a.list(ctx, "Namespace", "", managedSelector, func(item *unstructured.Unstructured) {
		if ids.IsPodNamespace(item.GetName()) && item.GetLabels()[LabelManaged] == "true" {
			out = append(out, item.GetName())
		}
	})
	if err != nil {
		return nil, fmt.Errorf("prune: %w", err)
	}
	sort.Strings(out)
	return out, nil
}

// listManaged lists the objects of kindList in namespace that carry
// hub.local/managed=true. Items that are already being deleted are left
// out; so is anything the apiserver returns outside the namespace or without
// the label (defence in depth).
func (a *Applier) listManaged(ctx context.Context, namespace string, kindList []string) ([]objRef, error) {
	var out []objRef
	for _, kind := range kindList {
		err := a.list(ctx, kind, namespace, managedSelector, func(item *unstructured.Unstructured) {
			if item.GetNamespace() != namespace || item.GetLabels()[LabelManaged] != "true" || item.GetDeletionTimestamp() != nil {
				return
			}
			out = append(out, objRef{Kind: kind, Namespace: namespace, Name: item.GetName()})
		})
		if err != nil {
			return nil, fmt.Errorf("prune: %w", err)
		}
	}
	return out, nil
}

// list pages through kind in namespace ("" = cluster-wide or cluster-scoped)
// with the label selector, calling fn for every item.
func (a *Applier) list(ctx context.Context, kind, namespace, selector string, fn func(*unstructured.Unstructured)) error {
	opts := metav1.ListOptions{LabelSelector: selector, Limit: listPageSize}
	for {
		list, err := a.resource(kind, namespace).List(ctx, opts)
		if err != nil {
			if namespace == "" {
				return fmt.Errorf("list %ss: %w", kind, err)
			}
			return fmt.Errorf("list %ss in %s: %w", kind, namespace, err)
		}
		for i := range list.Items {
			fn(&list.Items[i])
		}
		if list.GetContinue() == "" {
			return nil
		}
		opts.Continue = list.GetContinue()
	}
}
