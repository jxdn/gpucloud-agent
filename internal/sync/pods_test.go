package sync

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"
)

// Spec 13 §3.1 objects, trimmed to what the agent looks at.
const (
	podNS  = "hub-u-abcdefghij"
	podNS2 = "hub-u-bbbbbbbbbb"
	podA   = "pod-aaaaaaaaaa"
	podB   = "pod-bbbbbbbbbb"
	owner  = "hub:local:alice"
)

var (
	nsGVR  = kinds["Namespace"].gvr
	stsGVR = kinds["StatefulSet"].gvr
	pvcGVR = kinds["PersistentVolumeClaim"].gvr
	rbGVR  = kinds["RoleBinding"].gvr
	npGVR  = kinds["NetworkPolicy"].gvr
)

func podLabels(podID string) map[string]string {
	l := map[string]string{LabelManaged: "true", "app.kubernetes.io/managed-by": "hub"}
	if podID != "" {
		l[LabelPodID] = podID
	}
	return l
}

func podNamespace(name string) *unstructured.Unstructured {
	return object("v1", "Namespace", "", name, map[string]string{LabelManaged: "true", "hub.local/owner": name[4:]})
}

func roleBinding(namespace string) *unstructured.Unstructured {
	u := object("rbac.authorization.k8s.io/v1", "RoleBinding", namespace, PodUserRole, podLabels(""))
	u.Object["roleRef"] = map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": PodUserRole}
	u.Object["subjects"] = []any{map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": owner}}
	return u
}

func netpol(namespace string) *unstructured.Unstructured {
	return object("networking.k8s.io/v1", "NetworkPolicy", namespace, "hub-pods-default", podLabels(""))
}

func pvc(namespace, podID string) *unstructured.Unstructured {
	return object("v1", "PersistentVolumeClaim", namespace, podID+"-data", podLabels(podID))
}

// statefulSet renders a pod's StatefulSet with a safe pod template; edit
// may change the template spec.
func statefulSet(namespace, podID string, replicas int64, edit func(spec map[string]any)) *unstructured.Unstructured {
	u := object("apps/v1", "StatefulSet", namespace, podID, podLabels(podID))
	spec := map[string]any{
		"automountServiceAccountToken": false,
		"containers": []any{map[string]any{
			"name": "main", "image": "busybox",
			"securityContext": map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []any{"NET_RAW"}}},
		}},
		"volumes": []any{map[string]any{"name": "workspace", "persistentVolumeClaim": map[string]any{"claimName": podID + "-data"}}},
	}
	if edit != nil {
		edit(spec)
	}
	u.Object["spec"] = map[string]any{"replicas": replicas, "serviceName": podID, "template": map[string]any{"spec": spec}}
	return u
}

func podService(namespace, podID string) *unstructured.Unstructured {
	return object("v1", "Service", namespace, podID, podLabels(podID))
}

func podsState(t *testing.T, rev int64, namespaces []string, objs ...*unstructured.Unstructured) api.DesiredState {
	st := desiredState(t, rev, objs...)
	st.Namespaces = namespaces
	return st
}

func firstContainer(spec map[string]any) map[string]any {
	return spec["containers"].([]any)[0].(map[string]any)
}

func TestGuard(t *testing.T) {
	g, err := newGuard(ns, []string{ns, podNS})
	require.NoError(t, err)
	ctr := func(f func(c map[string]any)) func(map[string]any) {
		return func(spec map[string]any) { f(firstContainer(spec)) }
	}
	rbWith := func(f func(u *unstructured.Unstructured)) *unstructured.Unstructured {
		u := roleBinding(podNS)
		f(u)
		return u
	}
	tests := []struct {
		name    string
		obj     *unstructured.Unstructured
		wantErr string
	}{
		// Each kind, where it belongs.
		{name: "namespace", obj: podNamespace(podNS)},
		{name: "rolebinding", obj: roleBinding(podNS)},
		{name: "networkpolicy", obj: netpol(podNS)},
		{name: "pvc", obj: pvc(podNS, podA)},
		{name: "statefulset", obj: statefulSet(podNS, podA, 1, nil)},
		{name: "pod service", obj: podService(podNS, podA)},
		{name: "endpoint deployment", obj: deployment("inf-a", "ep-aaaaaaaaaa")},
		{name: "endpoint service", obj: service("inf-a", "ep-aaaaaaaaaa")},

		// Kinds and placement.
		{name: "configmap", obj: object("v1", "ConfigMap", podNS, "cm", podLabels("")), wantErr: `kind "ConfigMap" is not allowed`},
		{name: "clusterrolebinding", obj: object("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "x", podLabels("")), wantErr: "not allowed"},
		{name: "pod", obj: object("v1", "Pod", podNS, "p", podLabels("")), wantErr: "not allowed"},
		{name: "statefulset wrong group", obj: object("apps/v1beta1", "StatefulSet", podNS, podA, podLabels(podA)), wantErr: `want "apps/v1"`},
		{name: "deployment in pods namespace", obj: object("apps/v1", "Deployment", podNS, "d", podLabels("")), wantErr: `Deployment objects belong in "hub-workloads"`},
		{name: "statefulset in workloads", obj: statefulSet(ns, podA, 1, nil), wantErr: "StatefulSet objects belong in pods namespaces"},
		{name: "rolebinding in workloads", obj: func() *unstructured.Unstructured { u := roleBinding(ns); return u }(), wantErr: "belong in pods namespaces"},
		{name: "pvc in workloads", obj: pvc(ns, podA), wantErr: "belong in pods namespaces"},

		// Namespaces.
		{name: "bad namespace", obj: pvc("kube-system", podA), wantErr: `namespace "kube-system", only "hub-workloads" and hub-u-<user ID>`},
		{name: "pods namespace not in the set", obj: pvc(podNS2, podA), wantErr: `"hub-u-bbbbbbbbbb", which is not in the desired state's namespaces`},
		{name: "lookalike namespace", obj: pvc("hub-u-ABCDEFGHIJ", podA), wantErr: "only"},
		{name: "namespace object not a pods namespace", obj: object("v1", "Namespace", "", "kube-public", podLabels("")), wantErr: "only hub-u-<user ID> namespaces"},
		{name: "workloads namespace object", obj: object("v1", "Namespace", "", ns, podLabels("")), wantErr: "only hub-u-<user ID> namespaces"},
		{name: "namespace object not in the set", obj: podNamespace(podNS2), wantErr: "not in the desired state's namespaces"},
		{name: "namespace object with a namespace", obj: object("v1", "Namespace", podNS, podNS, podLabels("")), wantErr: "cluster-scoped"},
		{name: "namespace object unmanaged", obj: object("v1", "Namespace", "", podNS, nil), wantErr: "lacks the label hub.local/managed=true"},

		// Labels.
		{name: "no managed label", obj: object("v1", "PersistentVolumeClaim", podNS, "x", map[string]string{LabelPodID: podA}), wantErr: "lacks the label"},
		{name: "bad pod id", obj: pvc(podNS, "pod-UPPERCASE1"), wantErr: "malformed hub.local/pod-id"},

		// RoleBinding.
		{name: "rolebinding other name", obj: rbWith(func(u *unstructured.Unstructured) { u.SetName("admin") }), wantErr: `must be named "hub-pod-user"`},
		{name: "rolebinding to admin", obj: rbWith(func(u *unstructured.Unstructured) {
			u.Object["roleRef"] = map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "admin"}
		}), wantErr: `roleRef must be ClusterRole "hub-pod-user"`},
		{name: "rolebinding to a Role", obj: rbWith(func(u *unstructured.Unstructured) {
			u.Object["roleRef"] = map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": PodUserRole}
		}), wantErr: "roleRef must be"},
		{name: "rolebinding two subjects", obj: rbWith(func(u *unstructured.Unstructured) {
			u.Object["subjects"] = []any{
				map[string]any{"kind": "User", "name": owner},
				map[string]any{"kind": "User", "name": "hub:local:bob"},
			}
		}), wantErr: "exactly one subject, has 2"},
		{name: "rolebinding no subjects", obj: rbWith(func(u *unstructured.Unstructured) { delete(u.Object, "subjects") }), wantErr: "has 0"},
		{name: "rolebinding group subject", obj: rbWith(func(u *unstructured.Unstructured) {
			u.Object["subjects"] = []any{map[string]any{"kind": "Group", "name": "hub:users"}}
		}), wantErr: `must be a User, got "Group"`},
		{name: "rolebinding service account", obj: rbWith(func(u *unstructured.Unstructured) {
			u.Object["subjects"] = []any{map[string]any{"kind": "ServiceAccount", "name": "default", "namespace": podNS}}
		}), wantErr: "must be a User"},
		{name: "rolebinding system user", obj: rbWith(func(u *unstructured.Unstructured) {
			u.Object["subjects"] = []any{map[string]any{"kind": "User", "name": "system:admin"}}
		}), wantErr: "is not a hub user"},

		// Pod templates.
		{name: "hostNetwork", obj: statefulSet(podNS, podA, 1, func(s map[string]any) { s["hostNetwork"] = true }), wantErr: "hostNetwork"},
		{name: "hostPID", obj: statefulSet(podNS, podA, 1, func(s map[string]any) { s["hostPID"] = true }), wantErr: "hostPID"},
		{name: "hostIPC", obj: statefulSet(podNS, podA, 1, func(s map[string]any) { s["hostIPC"] = true }), wantErr: "hostIPC"},
		{name: "hostPath", obj: statefulSet(podNS, podA, 1, func(s map[string]any) {
			s["volumes"] = []any{map[string]any{"name": "root", "hostPath": map[string]any{"path": "/"}}}
		}), wantErr: `volume "root": hostPath`},
		{name: "privileged", obj: statefulSet(podNS, podA, 1, ctr(func(c map[string]any) {
			c["securityContext"] = map[string]any{"privileged": true}
		})), wantErr: `container "main": privileged`},
		{name: "privileged init container", obj: statefulSet(podNS, podA, 1, func(s map[string]any) {
			s["initContainers"] = []any{map[string]any{"name": "init", "image": "x", "securityContext": map[string]any{"privileged": true}}}
		}), wantErr: `container "init": privileged`},
		{name: "escalation", obj: statefulSet(podNS, podA, 1, ctr(func(c map[string]any) {
			c["securityContext"] = map[string]any{"allowPrivilegeEscalation": true}
		})), wantErr: "allowPrivilegeEscalation"},
		{name: "SYS_ADMIN", obj: statefulSet(podNS, podA, 1, ctr(func(c map[string]any) {
			c["securityContext"] = map[string]any{"capabilities": map[string]any{"add": []any{"NET_BIND_SERVICE", "SYS_ADMIN"}}}
		})), wantErr: `adding capability "SYS_ADMIN"`},
		{name: "NET_BIND_SERVICE ok", obj: statefulSet(podNS, podA, 1, ctr(func(c map[string]any) {
			c["securityContext"] = map[string]any{"capabilities": map[string]any{"add": []any{"NET_BIND_SERVICE"}}}
		}))},
		{name: "token mounted", obj: statefulSet(podNS, podA, 1, func(s map[string]any) { s["automountServiceAccountToken"] = true }), wantErr: "automountServiceAccountToken must be false"},
		{name: "token default", obj: statefulSet(podNS, podA, 1, func(s map[string]any) { delete(s, "automountServiceAccountToken") }), wantErr: "automountServiceAccountToken must be false"},
		{name: "deployment hostPath", obj: func() *unstructured.Unstructured {
			u := deployment("inf-a", "ep-aaaaaaaaaa")
			_ = unstructured.SetNestedSlice(u.Object, []any{map[string]any{"name": "h", "hostPath": map[string]any{"path": "/var"}}}, "spec", "template", "spec", "volumes")
			return u
		}(), wantErr: "hostPath"},
		{name: "template of the wrong type", obj: statefulSet(podNS, podA, 1, func(s map[string]any) { s["hostNetwork"] = "yes" }), wantErr: "spec.template.spec"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj, err := g.check(raw(t, tt.obj))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Nil(t, obj)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.obj.GetName(), obj.GetName())
		})
	}
}

func TestNewGuardRejectsBadNamespaces(t *testing.T) {
	for _, bad := range []string{"kube-system", "hub-system", "default", "hub-u-short", "hub-u-abcdefghij-x", ""} {
		_, err := newGuard(ns, []string{ns, bad})
		require.ErrorContains(t, err, "may not be managed", bad)
	}
	g, err := newGuard(ns, nil)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{ns: true}, g.namespaces, "old hubs: the workloads namespace only")
}

func TestApplyRejectsStateWithBadNamespace(t *testing.T) {
	c := newFakeDynamic(statefulSet(podNS, podB, 1, nil))
	err := NewApplier(c, ns, nil).Apply(context.Background(), podsState(t, 2, []string{ns, podNS, "kube-system"}, podNamespace(podNS)))
	require.ErrorContains(t, err, `namespace "kube-system" may not be managed`)
	require.Empty(t, c.Actions(), "nothing applied, listed or pruned")
}

func TestPlanPruneNamespaces(t *testing.T) {
	r := func(kind, namespace, name string) objRef { return objRef{kind, namespace, name} }
	tests := []struct {
		name              string
		existing, desired []objRef
		want              []objRef
	}{
		{name: "same name, other namespace is pruned",
			existing: []objRef{r("StatefulSet", podNS, podA), r("StatefulSet", podNS2, podA)},
			desired:  []objRef{r("StatefulSet", podNS, podA)},
			want:     []objRef{r("StatefulSet", podNS2, podA)}},
		{name: "PVC absent from desired is not pruned",
			existing: []objRef{r("PersistentVolumeClaim", podNS, podA+"-data"), r("StatefulSet", podNS, podA)},
			want:     []objRef{r("StatefulSet", podNS, podA)}},
		{name: "namespace absent from desired is not pruned",
			existing: []objRef{r("Namespace", "", podNS), r("RoleBinding", podNS, PodUserRole)},
			want:     []objRef{r("RoleBinding", podNS, PodUserRole)}},
		{name: "destroyed pod: its objects go, the disk stays",
			existing: []objRef{
				r("StatefulSet", podNS, podA), r("Service", podNS, podA), r("PersistentVolumeClaim", podNS, podA+"-data"),
				r("StatefulSet", podNS, podB), r("PersistentVolumeClaim", podNS, podB+"-data"),
				r("NetworkPolicy", podNS, "hub-pods-default"), r("RoleBinding", podNS, PodUserRole),
			},
			desired: []objRef{r("StatefulSet", podNS, podB), r("NetworkPolicy", podNS, "hub-pods-default"), r("RoleBinding", podNS, PodUserRole)},
			want:    []objRef{r("Service", podNS, podA), r("StatefulSet", podNS, podA)}},
		{name: "unknown kinds are never pruned", existing: []objRef{r("ConfigMap", podNS, "x"), r("Secret", ns, "y")}},
		{name: "sorted by namespace, kind, name",
			existing: []objRef{r("Service", podNS, "b"), r("Deployment", ns, "z"), r("RoleBinding", podNS, "a"), r("Service", ns, "a")},
			want:     []objRef{r("RoleBinding", podNS, "a"), r("Service", podNS, "b"), r("Deployment", ns, "z"), r("Service", ns, "a")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, planPrune(tt.existing, tt.desired))
		})
	}
}

// A full pods state: namespaces first, then the objects in spec 13 §4.2
// order, everything in its namespace.
func TestApplyPodsState(t *testing.T) {
	c := newFakeDynamic()
	st := podsState(t, 3, []string{ns, podNS},
		statefulSet(podNS, podA, 1, nil), podService(podNS, podA), deployment("inf-a", "ep-aaaaaaaaaa"),
		pvc(podNS, podA), netpol(podNS), roleBinding(podNS), podNamespace(podNS))
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st))

	var order []string
	for _, a := range actionsOf(c, "patch") {
		pa := a.(k8stesting.PatchActionImpl)
		order = append(order, pa.GetResource().Resource+"/"+pa.GetNamespace())
	}
	require.Equal(t, []string{
		"namespaces/", "rolebindings/" + podNS, "networkpolicies/" + podNS, "persistentvolumeclaims/" + podNS,
		"services/" + podNS, "statefulsets/" + podNS, "deployments/" + ns,
	}, order)
	require.True(t, exists(t, c, nsGVR, "", podNS))
	require.True(t, exists(t, c, stsGVR, podNS, podA))
	require.Equal(t, []PodRef{{ID: podA, Namespace: podNS, Replicas: 1}}, podRefs(st))

	// Again: nothing to prune, and the pods namespace was listed.
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st))
	require.Empty(t, actionsOf(c, "delete"))
	listed := map[string]bool{}
	for _, a := range actionsOf(c, "list") {
		la := a.(k8stesting.ListActionImpl)
		listed[la.GetResource().Resource+"/"+la.GetNamespace()] = true
		require.Equal(t, managedSelector, la.GetListRestrictions().Labels.String())
	}
	require.Equal(t, map[string]bool{
		"deployments/" + ns: true, "services/" + ns: true, "namespaces/": true,
		"statefulsets/" + podNS: true, "services/" + podNS: true, "networkpolicies/" + podNS: true, "rolebindings/" + podNS: true,
	}, listed, "never PVCs: they aren't pruned")
}

// Prune by absence covers every managed pods namespace, also ones that left
// the desired state, but never deletes PVCs, Namespaces, or unmanaged objects.
func TestApplyPrunesPodsNamespaces(t *testing.T) {
	c := newFakeDynamic(
		podNamespace(podNS), podNamespace(podNS2),
		object("v1", "Namespace", "", "hub-u-cccccccccc", nil), // not labelled managed
		statefulSet(podNS, podA, 1, nil), podService(podNS, podA), pvc(podNS, podA),
		statefulSet(podNS2, podB, 0, nil), pvc(podNS2, podB), roleBinding(podNS2), netpol(podNS2),
		statefulSet("hub-u-cccccccccc", "pod-cccccccccc", 1, nil),
		object("apps/v1", "StatefulSet", podNS, "not-ours", nil),
	)
	st := podsState(t, 4, []string{ns, podNS}, podNamespace(podNS), statefulSet(podNS, podA, 1, nil))
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st))

	require.True(t, exists(t, c, stsGVR, podNS, podA))
	require.False(t, exists(t, c, svcGVR, podNS, podA), "service no longer desired")
	require.True(t, exists(t, c, pvcGVR, podNS, podA+"-data"), "PVCs are never pruned")
	require.False(t, exists(t, c, stsGVR, podNS2, podB), "a namespace that left the state still counts")
	require.False(t, exists(t, c, rbGVR, podNS2, PodUserRole))
	require.False(t, exists(t, c, npGVR, podNS2, "hub-pods-default"))
	require.True(t, exists(t, c, pvcGVR, podNS2, podB+"-data"))
	require.True(t, exists(t, c, nsGVR, "", podNS2), "Namespaces are never pruned")
	require.True(t, exists(t, c, stsGVR, "hub-u-cccccccccc", "pod-cccccccccc"), "an unmanaged namespace is out of scope")
	require.True(t, exists(t, c, stsGVR, podNS, "not-ours"))
	for _, a := range actionsOf(c, "delete") {
		require.NotEqual(t, "persistentvolumeclaims", a.GetResource().Resource)
		require.NotEqual(t, "namespaces", a.GetResource().Resource)
	}
}

// An old hub (no namespaces) never touches pods namespaces, even to prune:
// the agent then manages hub-workloads only, as before.
func TestApplyOldStateLeavesPodsAlone(t *testing.T) {
	c := newFakeDynamic(podNamespace(podNS), statefulSet(podNS, podA, 1, nil), deployment("inf-old", "ep-oooooooooo"))
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), desiredState(t, 5, deployment("inf-a", "ep-aaaaaaaaaa"))))
	require.True(t, exists(t, c, stsGVR, podNS, podA))
	require.False(t, exists(t, c, deployGVR, ns, "inf-old"))
	for _, a := range c.Actions() {
		require.Equal(t, ns, a.GetNamespace(), "%s %s", a.GetVerb(), a.GetResource().Resource)
	}
}

func TestApplySkipsTerminatingNamespace(t *testing.T) {
	c := newFakeDynamic()
	c.PrependReactor("patch", "namespaces", func(a k8stesting.Action) (bool, runtime.Object, error) {
		u := podNamespace(a.(k8stesting.PatchActionImpl).GetName())
		_ = unstructured.SetNestedField(u.Object, "Terminating", "status", "phase")
		return true, u, nil
	})
	st := podsState(t, 6, []string{ns, podNS}, podNamespace(podNS), pvc(podNS, podA), statefulSet(podNS, podA, 1, nil), service("inf-a", "ep-aaaaaaaaaa"))
	err := NewApplier(c, ns, nil).Apply(context.Background(), st)
	require.ErrorContains(t, err, "apply PersistentVolumeClaim/hub-u-abcdefghij/pod-aaaaaaaaaa-data: namespace hub-u-abcdefghij is terminating; retried next cycle")
	require.ErrorContains(t, err, "apply StatefulSet/hub-u-abcdefghij/pod-aaaaaaaaaa: namespace hub-u-abcdefghij is terminating")
	require.True(t, exists(t, c, svcGVR, ns, "inf-a"), "other namespaces still apply")
	require.False(t, exists(t, c, pvcGVR, podNS, podA+"-data"))

	// A Namespace that fails to apply holds back its objects too.
	c = newFakeDynamic()
	c.PrependReactor("patch", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("admission denied")
	})
	err = NewApplier(c, ns, nil).Apply(context.Background(), st)
	require.ErrorContains(t, err, "apply Namespace/hub-u-abcdefghij: admission denied")
	require.ErrorContains(t, err, "namespace hub-u-abcdefghij was not applied")
	require.Len(t, actionsOf(c, "patch"), 2, "the namespace and the endpoint service only")
}

func TestRestartTarget(t *testing.T) {
	g, err := newGuard(ns, []string{ns, podNS})
	require.NoError(t, err)
	name, opts, err := restartTarget(g, api.RestartRef{Namespace: podNS, PodID: podA, UID: "uid-1"})
	require.NoError(t, err)
	require.Equal(t, podA+"-0", name)
	require.NotNil(t, opts.Preconditions)
	require.Equal(t, "uid-1", string(*opts.Preconditions.UID))

	for _, bad := range []api.RestartRef{
		{Namespace: podNS2, PodID: podA, UID: "u"}, // not managed
		{Namespace: ns, PodID: podA, UID: "u"},     // not a pods namespace
		{Namespace: podNS, PodID: "pod-x", UID: "u"},
		{Namespace: podNS, PodID: podA},
	} {
		_, _, err := restartTarget(g, bad)
		require.Error(t, err, "%+v", bad)
	}
}

func TestApplyRestartsWithUIDPrecondition(t *testing.T) {
	c := newFakeDynamic()
	var got []metav1.DeleteOptions
	c.PrependReactor("delete", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		da := a.(k8stesting.DeleteActionImpl)
		got = append(got, da.GetDeleteOptions())
		switch da.GetName() {
		case podA + "-0":
			return true, nil, nil
		case podB + "-0":
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, da.GetName(), errors.New("UID mismatch"))
		}
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, da.GetName())
	})
	st := podsState(t, 7, []string{ns, podNS}, podNamespace(podNS))
	st.RestartPods = []api.RestartRef{
		{Namespace: podNS, PodID: podA, UID: "uid-a"},
		{Namespace: podNS, PodID: podB, UID: "uid-old"},         // already restarted
		{Namespace: podNS, PodID: "pod-cccccccccc", UID: "uid"}, // gone
	}
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st), "mismatch and not found count as done")
	require.Len(t, got, 3)
	require.Equal(t, "uid-a", string(*got[0].Preconditions.UID))
	require.Equal(t, "uid-old", string(*got[1].Preconditions.UID))

	st.RestartPods = []api.RestartRef{{Namespace: "kube-system", PodID: podA, UID: "u"}}
	require.ErrorContains(t, NewApplier(c, ns, nil).Apply(context.Background(), st), "restart rejected")
}

func TestPlanPVCTombstone(t *testing.T) {
	tests := []struct {
		name string
		t    pvcTombstone
		want step
	}{
		{"not found is done", pvcTombstone{}, step{kind: stepDone}},
		{"already deleting is done", pvcTombstone{found: true, deleting: true, managed: true, podID: podA}, step{kind: stepDone}},
		{"unmanaged is skipped", pvcTombstone{found: true, podID: podA}, step{kind: stepSkip, reason: "the PVC is not a managed pod disk"}},
		{"no pod id is skipped", pvcTombstone{found: true, managed: true}, step{kind: stepSkip, reason: "the PVC is not a managed pod disk"}},
		{"StatefulSet before PVC", pvcTombstone{found: true, managed: true, podID: podA, sts: []string{podA}}, step{kind: stepDeleteSTS, names: []string{podA}}},
		{"waits while the StatefulSet goes", pvcTombstone{found: true, managed: true, podID: podA, stsGoing: true},
			step{kind: stepWait, reason: "the pod's StatefulSet is still being deleted"}},
		{"then the PVC", pvcTombstone{found: true, managed: true, podID: podA}, step{kind: stepDeletePVC}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { require.Equal(t, tt.want, tt.t.plan()) })
	}
}

func TestPlanNamespaceTombstone(t *testing.T) {
	tests := []struct {
		name string
		t    nsTombstone
		want stepKind
	}{
		{"not a pods namespace", nsTombstone{name: "kube-system", found: true, managed: true}, stepSkip},
		{"workloads namespace", nsTombstone{name: ns, found: true, managed: true}, stepSkip},
		{"not found is done", nsTombstone{name: podNS}, stepDone},
		{"terminating is done", nsTombstone{name: podNS, found: true, deleting: true, managed: true}, stepDone},
		{"unmanaged is skipped", nsTombstone{name: podNS, found: true}, stepSkip},
		{"a PVC left: wait", nsTombstone{name: podNS, found: true, managed: true, pvcs: 1}, stepWait},
		{"empty: delete", nsTombstone{name: podNS, found: true, managed: true}, stepDeleteNamespace},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { require.Equal(t, tt.want, tt.t.plan().kind) })
	}
}

// Destroy over three cycles: the StatefulSet goes first, then the PVC, then
// the namespace once no PVC is left. Waiting is never an error.
func TestApplyTombstones(t *testing.T) {
	c := newFakeDynamic(podNamespace(podNS), statefulSet(podNS, podA, 1, nil), pvc(podNS, podA),
		object("v1", "PersistentVolumeClaim", podNS, "foreign", nil))
	a := NewApplier(c, ns, nil)
	st := podsState(t, 8, []string{ns}, nil...)
	st.DeletePVCs = []api.ObjectRef{{Namespace: podNS, Name: podA + "-data"}}
	st.DeleteNamespaces = []string{podNS}

	// Cycle 1 still lists the StatefulSet as desired, so prune leaves it and
	// the tombstone alone must take it down before touching the PVC.
	st.Namespaces = []string{ns, podNS}
	st.Objects = []json.RawMessage{raw(t, podNamespace(podNS)), raw(t, statefulSet(podNS, podA, 1, nil))}
	require.NoError(t, a.Apply(context.Background(), st))
	require.False(t, exists(t, c, stsGVR, podNS, podA), "the StatefulSet goes first")
	require.True(t, exists(t, c, pvcGVR, podNS, podA+"-data"), "the PVC waits for the next cycle")

	st.Objects = []json.RawMessage{raw(t, podNamespace(podNS))}
	require.NoError(t, a.Apply(context.Background(), st))
	require.False(t, exists(t, c, pvcGVR, podNS, podA+"-data"))
	require.True(t, exists(t, c, nsGVR, "", podNS), "a foreign PVC is still in the namespace")

	require.NoError(t, c.Tracker().Delete(pvcGVR, podNS, "foreign"))
	st.Namespaces, st.Objects = []string{ns}, nil
	require.NoError(t, a.Apply(context.Background(), st))
	require.False(t, exists(t, c, nsGVR, "", podNS))

	// Everything gone: the tombstones are idempotent.
	require.NoError(t, a.Apply(context.Background(), st))
}

func TestTombstonesNeverTouchOthers(t *testing.T) {
	c := newFakeDynamic(
		object("v1", "PersistentVolumeClaim", podNS, "data", nil),        // not managed
		object("v1", "PersistentVolumeClaim", podNS, "x", podLabels("")), // managed, no pod id
		object("v1", "Namespace", "", podNS2, nil),                       // not managed
	)
	st := podsState(t, 9, []string{ns})
	st.DeletePVCs = []api.ObjectRef{{Namespace: podNS, Name: "data"}, {Namespace: podNS, Name: "x"}}
	st.DeleteNamespaces = []string{podNS2, "kube-system"}
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st), "skips are logged, not errors")
	require.True(t, exists(t, c, pvcGVR, podNS, "data"))
	require.True(t, exists(t, c, pvcGVR, podNS, "x"))
	require.True(t, exists(t, c, nsGVR, "", podNS2))
	require.Empty(t, actionsOf(c, "delete"))

	st.DeletePVCs = []api.ObjectRef{{Namespace: "kube-system", Name: "x"}}
	require.ErrorContains(t, NewApplier(c, ns, nil).Apply(context.Background(), st), `namespace "kube-system" may not be managed`)
}

func TestTombstonesWaitWhenStateRejected(t *testing.T) {
	c := newFakeDynamic(pvc(podNS, podA))
	st := podsState(t, 10, []string{ns, podNS}, object("v1", "ConfigMap", podNS, "cm", podLabels("")))
	st.DeletePVCs = []api.ObjectRef{{Namespace: podNS, Name: podA + "-data"}}
	err := NewApplier(c, ns, nil).Apply(context.Background(), st)
	require.ErrorContains(t, err, "tombstones wait too")
	require.True(t, exists(t, c, pvcGVR, podNS, podA+"-data"))
}

func TestPodRefs(t *testing.T) {
	st := podsState(t, 1, []string{ns, podNS, podNS2},
		statefulSet(podNS2, podB, 0, nil), statefulSet(podNS, podA, 1, nil), pvc(podNS, podA),
		object("apps/v1", "StatefulSet", podNS, "x", podLabels("pod-bad")))
	noReplicas := object("apps/v1", "StatefulSet", podNS, "pod-cccccccccc", podLabels("pod-cccccccccc"))
	st.Objects = append(st.Objects, raw(t, noReplicas), json.RawMessage(`not json`))
	require.Equal(t, []PodRef{
		{ID: podA, Namespace: podNS, Replicas: 1},
		{ID: podB, Namespace: podNS2, Replicas: 0},
		{ID: "pod-cccccccccc", Namespace: podNS, Replicas: 1},
	}, podRefs(st))
	require.Empty(t, podRefs(api.DesiredState{}))
}
