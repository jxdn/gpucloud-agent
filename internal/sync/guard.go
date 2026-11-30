package sync

import (
	"encoding/json"
	"fmt"

	"github.com/jxdn/gpucloud-api/ids"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/jxdn/gpucloud-agent/internal/kubeid"
)

// guard checks every desired object against hub bugs before it is applied
// (spec 09 §9.5, spec 13 §4.2, AGENTS.md). RBAC can't scope the agent by
// namespace prefix, so this is the control.
type guard struct {
	workloads  string          // HUB_WORKLOADS_NAMESPACE
	namespaces map[string]bool // the managed set; the workloads namespace alone for old hubs
}

// newGuard returns the guard for a desired state whose managed namespaces
// are nsList. An empty list (a hub without GPU pods) means the workloads
// namespace only. Every entry must be the workloads namespace or a pods
// namespace (^hub-u-[a-z2-7]{10}$); otherwise the whole state is rejected.
func newGuard(workloads string, nsList []string) (*guard, error) {
	g := &guard{workloads: workloads, namespaces: map[string]bool{}}
	if len(nsList) == 0 {
		g.namespaces[workloads] = true
		return g, nil
	}
	for _, n := range nsList {
		if n != workloads && !ids.IsPodNamespace(n) {
			return nil, fmt.Errorf("namespace %q may not be managed (only %q and hub-u-<user ID>)", n, workloads)
		}
		g.namespaces[n] = true
	}
	return g, nil
}

// check decodes one desired object and enforces the guard: an allowed kind
// with its apiVersion, a name, an allowed namespace in the managed set,
// hub.local/managed=true (so prune finds it again), a well-formed pod ID
// label if any, and the per-kind rules (Namespace names, the RoleBinding's
// role and subject, pod template security).
func (g *guard) check(raw json.RawMessage) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	if err := obj.UnmarshalJSON(raw); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	k, ok := kinds[obj.GetKind()]
	switch {
	case !ok:
		return nil, fmt.Errorf("kind %q is not allowed", obj.GetKind())
	case obj.GetAPIVersion() != k.apiVersion:
		return nil, fmt.Errorf("%s has apiVersion %q, want %q", obj.GetKind(), obj.GetAPIVersion(), k.apiVersion)
	case obj.GetName() == "":
		return nil, fmt.Errorf("%s has no metadata.name", obj.GetKind())
	}
	id := obj.GetKind() + "/" + obj.GetName()
	if err := g.checkNamespace(obj, k); err != nil {
		return nil, fmt.Errorf("%s: %w", id, err)
	}
	labels := obj.GetLabels()
	if labels[LabelManaged] != "true" {
		return nil, fmt.Errorf("%s lacks the label %s=true", id, LabelManaged)
	}
	if podID, ok := labels[LabelPodID]; ok && !ids.IsPodID(podID) {
		return nil, fmt.Errorf("%s has a malformed %s %q", id, LabelPodID, podID)
	}
	var err error
	switch obj.GetKind() {
	case "RoleBinding":
		err = checkRoleBinding(obj)
	case "StatefulSet", "Deployment":
		err = checkPodTemplate(obj, ids.IsPodNamespace(obj.GetNamespace()))
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", id, err)
	}
	return obj, nil
}

// checkNamespace enforces where an object may live. A Namespace must be a
// pods namespace in the managed set. A namespaced object must be in the
// managed set, in a namespace its kind allows: Deployments in the workloads
// namespace, the pod kinds in pods namespaces, Services in either.
func (g *guard) checkNamespace(obj *unstructured.Unstructured, k kind) error {
	ns := obj.GetNamespace()
	if k.where == clusterScoped {
		switch {
		case ns != "":
			return fmt.Errorf("is cluster-scoped but has namespace %q", ns)
		case !ids.IsPodNamespace(obj.GetName()):
			return fmt.Errorf("only hub-u-<user ID> namespaces may be created")
		case !g.namespaces[obj.GetName()]:
			return fmt.Errorf("is not in the desired state's namespaces")
		}
		return nil
	}
	var here where
	switch {
	case ns == g.workloads:
		here = inWorkloads
	case ids.IsPodNamespace(ns):
		here = inPods
	default:
		return fmt.Errorf("is in namespace %q, only %q and hub-u-<user ID> are allowed", ns, g.workloads)
	}
	switch {
	case !g.namespaces[ns]:
		return fmt.Errorf("is in namespace %q, which is not in the desired state's namespaces", ns)
	case k.where&here == 0 && here == inWorkloads:
		return fmt.Errorf("%s objects belong in pods namespaces, not %q", obj.GetKind(), ns)
	case k.where&here == 0:
		return fmt.Errorf("%s objects belong in %q, not %q", obj.GetKind(), g.workloads, ns)
	}
	return nil
}

// checkRoleBinding allows only the pod owner's binding (spec 13 §3.1):
// named hub-pod-user, referencing ClusterRole hub-pod-user, with exactly one
// subject, a hub user identity.
func checkRoleBinding(obj *unstructured.Unstructured) error {
	if obj.GetName() != PodUserRole {
		return fmt.Errorf("a RoleBinding must be named %q", PodUserRole)
	}
	ref, _, _ := unstructured.NestedStringMap(obj.Object, "roleRef")
	if ref["apiGroup"] != "rbac.authorization.k8s.io" || ref["kind"] != "ClusterRole" || ref["name"] != PodUserRole {
		return fmt.Errorf("roleRef must be ClusterRole %q, got %s %q", PodUserRole, ref["kind"], ref["name"])
	}
	subjects, _, _ := unstructured.NestedSlice(obj.Object, "subjects")
	if len(subjects) != 1 {
		return fmt.Errorf("must have exactly one subject, has %d", len(subjects))
	}
	s, _ := subjects[0].(map[string]any)
	kind, _ := s["kind"].(string)
	name, _ := s["name"].(string)
	group, _ := s["apiGroup"].(string)
	_, hasNS := s["namespace"]
	switch {
	case kind != "User" || hasNS || (group != "" && group != "rbac.authorization.k8s.io"):
		return fmt.Errorf("the subject must be a User, got %q", kind)
	case !kubeid.UserRe.MatchString(name):
		return fmt.Errorf("the subject %q is not a hub user", name)
	}
	return nil
}

// allowedCapability is the only capability a pod template may add.
const allowedCapability = "NET_BIND_SERVICE"

// checkPodTemplate rejects pod templates that could escape the container
// (spec 13 §4.2, defence in depth: the hub never renders these): host
// namespaces, hostPath volumes, privileged or escalating containers, added
// capabilities other than NET_BIND_SERVICE, and, in pods namespaces, a
// mounted ServiceAccount token.
func checkPodTemplate(obj *unstructured.Unstructured, podsNamespace bool) error {
	raw, found, err := unstructured.NestedMap(obj.Object, "spec", "template", "spec")
	switch {
	case err != nil:
		return fmt.Errorf("spec.template.spec: %w", err)
	case !found:
		return nil // no pods to run; the apiserver rejects such an object anyway
	}
	var spec corev1.PodSpec
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &spec); err != nil {
		return fmt.Errorf("spec.template.spec: %w", err)
	}
	switch {
	case spec.HostNetwork:
		return fmt.Errorf("hostNetwork is not allowed")
	case spec.HostPID:
		return fmt.Errorf("hostPID is not allowed")
	case spec.HostIPC:
		return fmt.Errorf("hostIPC is not allowed")
	case podsNamespace && (spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken):
		return fmt.Errorf("automountServiceAccountToken must be false")
	}
	for _, v := range spec.Volumes {
		if v.HostPath != nil {
			return fmt.Errorf("volume %q: hostPath is not allowed", v.Name)
		}
	}
	containers := append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...)
	for _, e := range spec.EphemeralContainers {
		containers = append(containers, corev1.Container{Name: e.Name, SecurityContext: e.SecurityContext})
	}
	for _, c := range containers {
		sc := c.SecurityContext
		if sc == nil {
			continue
		}
		switch {
		case sc.Privileged != nil && *sc.Privileged:
			return fmt.Errorf("container %q: privileged is not allowed", c.Name)
		case sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation:
			return fmt.Errorf("container %q: allowPrivilegeEscalation is not allowed", c.Name)
		}
		if sc.Capabilities != nil {
			for _, cap := range sc.Capabilities.Add {
				if cap != allowedCapability {
					return fmt.Errorf("container %q: adding capability %q is not allowed", c.Name, cap)
				}
			}
		}
	}
	return nil
}
