package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	"github.com/jxdn/gpucloud-api/api"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

// FieldManager is the server-side apply field manager (spec 09 §9.5).
const FieldManager = "hub-agent"

// Labels the hub puts on every object it renders (spec 09 §8.2).
const (
	LabelManaged    = "hub.local/managed"
	LabelEndpointID = "hub.local/endpoint-id"
)

// kinds are the only objects the agent ever applies or prunes (spec 09 §9.5,
// AGENTS.md): the kind, the apiVersion it must carry and its resource.
var kinds = map[string]struct {
	apiVersion string
	gvr        schema.GroupVersionResource
}{
	"Deployment": {"apps/v1", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}},
	"Service":    {"v1", schema.GroupVersionResource{Version: "v1", Resource: "services"}},
}

// pruneOrder is the order prune lists and deletes the kinds in.
var pruneOrder = []string{"Deployment", "Service"}

// objRef names an object in the workloads namespace.
type objRef struct {
	Kind string
	Name string
}

func (r objRef) String() string { return r.Kind + "/" + r.Name }

// Applier applies a desired state to the cluster with server-side apply and
// prunes managed objects that are no longer wanted.
type Applier struct {
	client    dynamic.Interface
	namespace string
	log       *slog.Logger
}

// NewApplier returns an Applier that works only in namespace (the
// HUB_WORKLOADS_NAMESPACE, "hub-workloads"). log may be nil.
func NewApplier(client dynamic.Interface, namespace string, log *slog.Logger) *Applier {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Applier{client: client, namespace: namespace, log: log}
}

// Apply makes the cluster match st (spec 09 §9.5). Every object that passes
// checkObject is applied, even when others fail; then managed objects not in
// st are pruned. Pruning is skipped when any object was rejected or st is for
// another namespace: a hub bug must never delete workloads. The result joins
// every error; nil means the whole state was applied.
func (a *Applier) Apply(ctx context.Context, st api.DesiredState) error {
	if st.Namespace != a.namespace {
		return fmt.Errorf("desired state is for namespace %q, the agent manages only %q: nothing applied", st.Namespace, a.namespace)
	}
	var errs []error
	rejected := false
	desired := make([]objRef, 0, len(st.Objects))
	seen := make(map[objRef]bool, len(st.Objects))
	for i, raw := range st.Objects {
		obj, err := checkObject(raw, a.namespace)
		var ref objRef
		if err == nil {
			ref = objRef{Kind: obj.GetKind(), Name: obj.GetName()}
			if seen[ref] {
				err = fmt.Errorf("%s appears twice", ref)
			}
			seen[ref] = true
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("object %d rejected: %w", i, err))
			rejected = true
			continue
		}
		desired = append(desired, ref)
		if err := a.apply(ctx, obj); err != nil {
			errs = append(errs, fmt.Errorf("apply %s: %w", ref, err))
		}
	}
	if rejected {
		errs = append(errs, errors.New("prune skipped because the desired state has rejected objects"))
	} else if err := a.prune(ctx, desired); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// apply server-side applies one checked object, taking ownership of its
// fields from any other manager (Force), as spec 09 §9.5 says.
func (a *Applier) apply(ctx context.Context, obj *unstructured.Unstructured) error {
	data, err := obj.MarshalJSON()
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	force := true
	_, err = a.client.Resource(kinds[obj.GetKind()].gvr).Namespace(a.namespace).Patch(ctx,
		obj.GetName(), types.ApplyPatchType, data, metav1.PatchOptions{FieldManager: FieldManager, Force: &force})
	if err != nil {
		return err
	}
	a.log.Debug("applied", slog.String("kind", obj.GetKind()), slog.String("name", obj.GetName()))
	return nil
}

// checkObject decodes one desired object and enforces the guard against hub
// bugs (spec 09 §9.5, AGENTS.md): only a Deployment (apps/v1) or a Service
// (v1), named, in namespace, carrying hub.local/managed=true so that a later
// prune can find it again. Anything else is rejected.
func checkObject(raw json.RawMessage, namespace string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	if err := obj.UnmarshalJSON(raw); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	k, ok := kinds[obj.GetKind()]
	switch {
	case !ok:
		return nil, fmt.Errorf("kind %q is not allowed (only Deployment and Service)", obj.GetKind())
	case obj.GetAPIVersion() != k.apiVersion:
		return nil, fmt.Errorf("%s has apiVersion %q, want %q", obj.GetKind(), obj.GetAPIVersion(), k.apiVersion)
	case obj.GetName() == "":
		return nil, fmt.Errorf("%s has no metadata.name", obj.GetKind())
	case obj.GetNamespace() != namespace:
		return nil, fmt.Errorf("%s/%s is in namespace %q, only %q is allowed", obj.GetKind(), obj.GetName(), obj.GetNamespace(), namespace)
	case obj.GetLabels()[LabelManaged] != "true":
		return nil, fmt.Errorf("%s/%s lacks the label %s=true", obj.GetKind(), obj.GetName(), LabelManaged)
	}
	return obj, nil
}

// endpointIDs returns the distinct hub.local/endpoint-id labels of the
// objects in st, sorted. Objects that don't decode are skipped.
func endpointIDs(st api.DesiredState) []string {
	set := map[string]bool{}
	for _, raw := range st.Objects {
		var obj unstructured.Unstructured
		if obj.UnmarshalJSON(raw) != nil {
			continue
		}
		if id := obj.GetLabels()[LabelEndpointID]; id != "" {
			set[id] = true
		}
	}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}
