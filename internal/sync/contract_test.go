package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

// hubStateFile is a desired state rendered by the hub's own
// internal/desired (Catalog.State) for four endpoints: mock, llamacpp with
// GPUs, replicas, resources, extra args and env, vllm with 2 GPUs, and a
// deleting mock endpoint that must not appear. Regenerate it from
// gpucloud-hub when the hub's rendering changes; the hub and the agent are
// written separately, so this file is the contract between them.
const hubStateFile = "hub-desired-state.json"

func loadHubState(t *testing.T) api.DesiredState {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", hubStateFile))
	require.NoError(t, err)
	var st api.DesiredState
	require.NoError(t, json.Unmarshal(data, &st))
	return st
}

// strictDecode decodes raw into v, failing on any field v doesn't have: the
// hub renders with its own structs, so a misspelt JSON tag would otherwise
// be dropped silently by server-side apply.
func strictDecode(t *testing.T, raw json.RawMessage, v any) {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	require.NoError(t, dec.Decode(v))
}

// The hub's real rendering passes the agent's guard, applies in full, and
// yields the endpoint IDs the status report needs.
func TestHubRenderedStateApplies(t *testing.T) {
	st := loadHubState(t)
	require.Equal(t, ns, st.Namespace)
	require.Len(t, st.Objects, 6, "3 live endpoints x (Deployment, Service); the deleting one is left out")

	c := newFakeDynamic()
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st))
	for _, name := range []string{"inf-big", "inf-llama", "inf-mock-one"} {
		require.True(t, exists(t, c, deployGVR, ns, name), "deployment %s", name)
		require.True(t, exists(t, c, svcGVR, ns, name), "service %s", name)
	}
	require.False(t, exists(t, c, deployGVR, ns, "inf-gone"))
	for _, a := range actionsOf(c, "patch") {
		require.Equal(t, ns, a.GetNamespace())
	}
	require.Equal(t, []string{"ep-aaaaaaaaaa", "ep-bbbbbbbbbb", "ep-cccccccccc"}, endpointIDs(st))

	// Applying the same state again prunes nothing.
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st))
	require.Empty(t, actionsOf(c, "delete"))
}

// Spec 13 §4.2: a hub without GPU pods sends no namespaces, tombstones or
// restarts. Such a state still applies exactly as before: only Deployments
// and Services, only in the workloads namespace, and prune lists nothing
// else (no pods namespaces, no kinds the old install manifest can't read).
func TestOldStyleStateAppliesAsBefore(t *testing.T) {
	st := loadHubState(t)
	require.Nil(t, st.Namespaces)
	require.Nil(t, st.DeletePVCs)
	require.Nil(t, st.DeleteNamespaces)
	require.Nil(t, st.RestartPods)
	require.Empty(t, podRefs(st))

	c := newFakeDynamic(podNamespace(podNS), statefulSet(podNS, podA, 1, nil))
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), st))
	for _, a := range c.Actions() {
		require.Equal(t, ns, a.GetNamespace(), "%s %s", a.GetVerb(), a.GetResource())
		require.Contains(t, []string{"deployments", "services"}, a.GetResource().Resource, a.GetVerb())
	}
	require.True(t, exists(t, c, stsGVR, podNS, podA), "pods namespaces are not this hub's")
}

// Every rendered object is a valid apps/v1 Deployment or v1 Service with
// no unknown fields, and the pieces the agent, the status collector and the
// hub's /ep proxy depend on line up.
func TestHubRenderedObjectsMatchKubernetesTypes(t *testing.T) {
	st := loadHubState(t)
	deps := map[string]appsv1.Deployment{}
	svcs := map[string]corev1.Service{}
	for _, raw := range st.Objects {
		obj, err := checkObject(raw, ns)
		require.NoError(t, err)
		switch obj.GetKind() {
		case "Deployment":
			var d appsv1.Deployment
			strictDecode(t, raw, &d)
			deps[d.Name] = d
		case "Service":
			var s corev1.Service
			strictDecode(t, raw, &s)
			svcs[s.Name] = s
		}
	}
	require.Len(t, deps, 3)
	require.Len(t, svcs, 3)

	for name, d := range deps {
		id := d.Labels[LabelEndpointID]
		require.NotEmpty(t, id, "%s: the status collector keys Deployments by %s", name, LabelEndpointID)
		require.Equal(t, "true", d.Labels[LabelManaged], name)

		// The selector picks the pod template, and the template carries the
		// labels the collector lists pods by.
		tmpl := d.Spec.Template.Labels
		require.Equal(t, map[string]string{LabelEndpointID: id}, d.Spec.Selector.MatchLabels, name)
		require.Equal(t, id, tmpl[LabelEndpointID], name)
		require.Equal(t, "true", tmpl[LabelManaged], name)
		require.NotNil(t, d.Spec.Replicas, name)

		// The Service of the same name selects the same pods, listens on
		// 8000 (the hub's /ep proxy targets /svc/hub-workloads/inf-{name}/8000)
		// and targets a named container port that exists.
		s, ok := svcs[name]
		require.True(t, ok, "service %s", name)
		require.Equal(t, id, s.Labels[LabelEndpointID], name)
		require.Equal(t, d.Spec.Selector.MatchLabels, s.Spec.Selector, name)
		require.Len(t, s.Spec.Ports, 1, name)
		require.EqualValues(t, 8000, s.Spec.Ports[0].Port, name)
		require.Len(t, d.Spec.Template.Spec.Containers, 1, name)
		ctr := d.Spec.Template.Spec.Containers[0]
		found := false
		for _, p := range ctr.Ports {
			if p.Name == s.Spec.Ports[0].TargetPort.StrVal {
				found = true
			}
		}
		require.True(t, found, "%s: service targetPort %q is not a container port", name, s.Spec.Ports[0].TargetPort.String())
		require.NotNil(t, ctr.ReadinessProbe, name)
		require.NotNil(t, ctr.StartupProbe, name)
	}
}
