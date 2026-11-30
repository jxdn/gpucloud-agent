package sync

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

// FieldManager is the server-side apply field manager (spec 09 §9.5).
const FieldManager = "hub-agent"

// Labels the hub puts on every object it renders (spec 09 §8.2, spec 13 §3.1).
const (
	LabelManaged    = "hub.local/managed"
	LabelEndpointID = "hub.local/endpoint-id"
	LabelPodID      = "hub.local/pod-id"
)

// PodUserRole is the ClusterRole (installed by the install manifest) that a
// pod namespace's RoleBinding grants to the pod's owner, and the only name
// that RoleBinding may have (spec 13 §3.1, §4.3).
const PodUserRole = "hub-pod-user"

// where says which namespaces a kind may be applied in.
type where int

const (
	inWorkloads   where = 1 << iota // the workloads namespace (hub-workloads)
	inPods                          // a per-user pods namespace (hub-u-*)
	clusterScoped                   // no namespace (Namespace objects)
)

type kind struct {
	apiVersion string
	gvr        schema.GroupVersionResource
	where      where
	rank       int  // apply order (spec 13 §4.2): namespaces first
	prune      bool // pruned by absence; PVCs and Namespaces never are
}

// kinds are the only objects the agent ever applies or prunes (spec 09
// §9.5, spec 13 §4.2, AGENTS.md). Deployments stay in the workloads
// namespace (the agent's only Deployment rights are there); the pod kinds
// live only in pod namespaces; Services serve both.
var kinds = map[string]kind{
	"Namespace":             {"v1", gvr("", "namespaces"), clusterScoped, 0, false},
	"RoleBinding":           {"rbac.authorization.k8s.io/v1", gvr("rbac.authorization.k8s.io", "rolebindings"), inPods, 1, true},
	"NetworkPolicy":         {"networking.k8s.io/v1", gvr("networking.k8s.io", "networkpolicies"), inPods, 2, true},
	"PersistentVolumeClaim": {"v1", gvr("", "persistentvolumeclaims"), inPods, 3, false},
	"Service":               {"v1", gvr("", "services"), inWorkloads | inPods, 4, true},
	"StatefulSet":           {"apps/v1", gvr("apps", "statefulsets"), inPods, 5, true},
	"Deployment":            {"apps/v1", gvr("apps", "deployments"), inWorkloads, 6, true},
}

// podsGVR is used only to restart pods (spec 13 §3.2).
var podsGVR = gvr("", "pods")

func gvr(group, resource string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: group, Version: "v1", Resource: resource}
}

// objRef names an object; Namespace is "" for a Namespace object.
type objRef struct {
	Kind      string
	Namespace string
	Name      string
}

func (r objRef) String() string {
	if r.Namespace == "" {
		return r.Kind + "/" + r.Name
	}
	return r.Kind + "/" + r.Namespace + "/" + r.Name
}

// Applier applies a desired state to the cluster with server-side apply and
// prunes managed objects that are no longer wanted.
type Applier struct {
	client    dynamic.Interface
	namespace string
	log       *slog.Logger
}

// NewApplier returns an Applier whose workloads namespace is namespace (the
// HUB_WORKLOADS_NAMESPACE, "hub-workloads"). log may be nil.
func NewApplier(client dynamic.Interface, namespace string, log *slog.Logger) *Applier {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Applier{client: client, namespace: namespace, log: log}
}

// Apply makes the cluster match st (spec 09 §9.5, spec 13 §4.2), in order:
// Namespaces, then RoleBindings, NetworkPolicies, PVCs, Services,
// StatefulSets and Deployments; restarts; prune; tombstones. Every object
// that passes the guard is applied, even when others fail. Prune and
// tombstones are skipped when any object was rejected, and nothing happens
// when st is for another workloads namespace or names a namespace the agent
// may not manage: a hub bug must never delete workloads. The result joins
// every error; nil means the whole state was applied (a tombstone that is
// still waiting is not an error).
//
// A state without Namespaces comes from a hub without GPU pods: the agent
// then manages, and prunes, the workloads namespace only.
func (a *Applier) Apply(ctx context.Context, st api.DesiredState) error {
	if st.Namespace != a.namespace {
		return fmt.Errorf("desired state is for namespace %q, the agent manages only %q: nothing applied", st.Namespace, a.namespace)
	}
	g, err := newGuard(a.namespace, st.Namespaces)
	if err != nil {
		return fmt.Errorf("desired state rejected, nothing applied: %w", err)
	}

	var errs []error
	rejected := false
	type checked struct {
		obj *unstructured.Unstructured
		ref objRef
	}
	objs := make([]checked, 0, len(st.Objects))
	desired := make([]objRef, 0, len(st.Objects))
	seen := make(map[objRef]bool, len(st.Objects))
	for i, raw := range st.Objects {
		obj, err := g.check(raw)
		var ref objRef
		if err == nil {
			ref = objRef{Kind: obj.GetKind(), Namespace: obj.GetNamespace(), Name: obj.GetName()}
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
		objs = append(objs, checked{obj, ref})
		desired = append(desired, ref)
	}
	sort.SliceStable(objs, func(i, j int) bool { return kinds[objs[i].ref.Kind].rank < kinds[objs[j].ref.Kind].rank })

	// notReady holds the namespaces whose objects can't be applied this
	// cycle: the Namespace failed to apply, or is being deleted.
	notReady := map[string]string{}
	for _, c := range objs {
		if why, ok := notReady[c.ref.Namespace]; ok && c.ref.Namespace != "" {
			errs = append(errs, fmt.Errorf("apply %s: namespace %s %s; retried next cycle", c.ref, c.ref.Namespace, why))
			continue
		}
		live, err := a.apply(ctx, c.obj)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("apply %s: %w", c.ref, err))
			if c.ref.Kind == "Namespace" {
				notReady[c.ref.Name] = "was not applied"
			}
		case c.ref.Kind == "Namespace" && terminating(live):
			notReady[c.ref.Name] = "is terminating"
		}
	}

	errs = append(errs, a.restart(ctx, g, st.RestartPods)...)

	if rejected {
		errs = append(errs, errors.New("prune skipped because the desired state has rejected objects (tombstones wait too)"))
		return errors.Join(errs...)
	}
	if err := a.prune(ctx, desired, len(st.Namespaces) > 0); err != nil {
		errs = append(errs, err)
	}
	errs = append(errs, a.tombstones(ctx, st.DeletePVCs, st.DeleteNamespaces)...)
	return errors.Join(errs...)
}

// apply server-side applies one checked object, taking ownership of its
// fields from any other manager (Force), as spec 09 §9.5 says. It returns
// the object as the apiserver now has it.
func (a *Applier) apply(ctx context.Context, obj *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	data, err := obj.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("encode: %w", err)
	}
	force := true
	live, err := a.resource(obj.GetKind(), obj.GetNamespace()).Patch(ctx,
		obj.GetName(), types.ApplyPatchType, data, metav1.PatchOptions{FieldManager: FieldManager, Force: &force})
	if err != nil {
		return nil, err
	}
	a.log.Debug("applied", slog.String("kind", obj.GetKind()), slog.String("namespace", obj.GetNamespace()), slog.String("name", obj.GetName()))
	return live, nil
}

// resource returns the client for kind in namespace ("" for cluster-scoped).
func (a *Applier) resource(kind, namespace string) dynamic.ResourceInterface {
	r := a.client.Resource(kinds[kind].gvr)
	if namespace == "" {
		return r
	}
	return r.Namespace(namespace)
}

// terminating reports whether a live Namespace is being deleted.
func terminating(ns *unstructured.Unstructured) bool {
	if ns == nil {
		return false
	}
	phase, _, _ := unstructured.NestedString(ns.Object, "status", "phase")
	return ns.GetDeletionTimestamp() != nil || phase == "Terminating"
}

// restart deletes the Kubernetes pod <podId>-0 of each ref, only if its UID
// still matches (spec 13 §3.2, §4.2): the StatefulSet recreates it on the
// same node. A UID mismatch (the restart already happened) or a missing pod
// counts as done, so a ref the hub keeps sending restarts once.
func (a *Applier) restart(ctx context.Context, g *guard, refs []api.RestartRef) []error {
	var errs []error
	for _, ref := range refs {
		name, opts, err := restartTarget(g, ref)
		if err != nil {
			errs = append(errs, fmt.Errorf("restart rejected: %w", err))
			continue
		}
		err = a.client.Resource(podsGVR).Namespace(ref.Namespace).Delete(ctx, name, opts)
		switch {
		case err == nil:
			a.log.Info("restarted pod", slog.String("namespace", ref.Namespace), slog.String("pod", name))
		case apierrors.IsNotFound(err), apierrors.IsConflict(err): // gone, or already replaced
		default:
			errs = append(errs, fmt.Errorf("restart %s/%s: %w", ref.Namespace, name, err))
		}
	}
	return errs
}

// restartTarget checks a restart ref and returns the pod to delete and the
// delete options carrying the UID precondition.
func restartTarget(g *guard, ref api.RestartRef) (string, metav1.DeleteOptions, error) {
	switch {
	case !ids.IsPodNamespace(ref.Namespace) || !g.namespaces[ref.Namespace]:
		return "", metav1.DeleteOptions{}, fmt.Errorf("pod %s: namespace %q is not a managed pods namespace", ref.PodID, ref.Namespace)
	case !ids.IsPodID(ref.PodID):
		return "", metav1.DeleteOptions{}, fmt.Errorf("pod ID %q is malformed", ref.PodID)
	case ref.UID == "":
		return "", metav1.DeleteOptions{}, fmt.Errorf("pod %s: no UID", ref.PodID)
	}
	uid := types.UID(ref.UID)
	return ref.PodID + "-0", metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}, nil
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

// PodRef is a GPU pod in an applied desired state: its ID, namespace and
// the replicas its StatefulSet asks for (1 running, 0 stopped).
type PodRef struct {
	ID        string
	Namespace string
	Replicas  int32
}

// podRefs returns the GPU pods of st, one per StatefulSet with a valid
// hub.local/pod-id, sorted by ID. A missing spec.replicas means 1, as in
// Kubernetes. Objects that don't decode are skipped.
func podRefs(st api.DesiredState) []PodRef {
	var out []PodRef
	seen := map[string]bool{}
	for _, raw := range st.Objects {
		var obj unstructured.Unstructured
		if obj.UnmarshalJSON(raw) != nil || obj.GetKind() != "StatefulSet" {
			continue
		}
		id := obj.GetLabels()[LabelPodID]
		if !ids.IsPodID(id) || seen[id] {
			continue
		}
		seen[id] = true
		replicas, found, err := unstructured.NestedInt64(obj.Object, "spec", "replicas")
		if !found || err != nil {
			replicas = 1
		}
		out = append(out, PodRef{ID: id, Namespace: obj.GetNamespace(), Replicas: int32(replicas)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
