package sync

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// listPageSize bounds each list call while pruning.
const listPageSize = 500

// planPrune returns the existing objects that are not in desired, sorted by
// kind then name (spec 09 §9.5). existing must hold only managed objects of
// the workloads namespace; prune ensures that.
func planPrune(existing, desired []objRef) []objRef {
	want := make(map[objRef]bool, len(desired))
	for _, r := range desired {
		want[r] = true
	}
	var out []objRef
	seen := make(map[objRef]bool, len(existing))
	for _, r := range existing {
		if want[r] || seen[r] {
			continue
		}
		seen[r] = true
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// prune deletes the managed Deployments and Services in the workloads
// namespace that are not in desired. Only objects labelled
// hub.local/managed=true are ever listed, so objects the hub did not create
// are never touched. A failed delete doesn't stop the others.
func (a *Applier) prune(ctx context.Context, desired []objRef) error {
	existing, err := a.listManaged(ctx)
	if err != nil {
		return err
	}
	var errs []error
	policy := metav1.DeletePropagationBackground
	for _, ref := range planPrune(existing, desired) {
		err := a.client.Resource(kinds[ref.Kind].gvr).Namespace(a.namespace).Delete(ctx, ref.Name,
			metav1.DeleteOptions{PropagationPolicy: &policy})
		switch {
		case err == nil:
			a.log.Info("pruned", slog.String("kind", ref.Kind), slog.String("name", ref.Name))
		case apierrors.IsNotFound(err): // already gone
		default:
			errs = append(errs, fmt.Errorf("prune %s: %w", ref, err))
		}
	}
	return errors.Join(errs...)
}

// listManaged lists the Deployments and Services in the workloads namespace
// that carry hub.local/managed=true. Items that are already being deleted
// are left out; so is anything the apiserver returns outside the namespace
// or without the label (defence in depth).
func (a *Applier) listManaged(ctx context.Context) ([]objRef, error) {
	var out []objRef
	for _, kind := range pruneOrder {
		opts := metav1.ListOptions{LabelSelector: LabelManaged + "=true", Limit: listPageSize}
		for {
			list, err := a.client.Resource(kinds[kind].gvr).Namespace(a.namespace).List(ctx, opts)
			if err != nil {
				return nil, fmt.Errorf("prune: list %ss: %w", kind, err)
			}
			for _, item := range list.Items {
				if item.GetNamespace() != a.namespace || item.GetLabels()[LabelManaged] != "true" ||
					item.GetDeletionTimestamp() != nil {
					continue
				}
				out = append(out, objRef{Kind: kind, Name: item.GetName()})
			}
			if list.GetContinue() == "" {
				break
			}
			opts.Continue = list.GetContinue()
		}
	}
	return out, nil
}
