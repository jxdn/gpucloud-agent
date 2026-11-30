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
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"
)

func TestCheckObject(t *testing.T) {
	labels := managedLabels("ep-aaaaaaaaaa")
	tests := []struct {
		name    string
		raw     string
		obj     *unstructured.Unstructured
		wantErr string
	}{
		{name: "deployment", obj: deployment("inf-a", "ep-aaaaaaaaaa")},
		{name: "service", obj: service("inf-a", "ep-aaaaaaaaaa")},
		{name: "configmap", obj: object("v1", "ConfigMap", ns, "cm", labels), wantErr: `kind "ConfigMap" is not allowed`},
		{name: "secret", obj: object("v1", "Secret", ns, "s", labels), wantErr: `kind "Secret" is not allowed`},
		{name: "cluster role", obj: object("rbac.authorization.k8s.io/v1", "ClusterRole", "", "r", labels), wantErr: "not allowed"},
		{name: "wrong namespace", obj: object("apps/v1", "Deployment", "kube-system", "inf-a", labels), wantErr: `namespace "kube-system", only "hub-workloads"`},
		{name: "agent namespace", obj: object("v1", "Service", "hub-system", "inf-a", labels), wantErr: `namespace "hub-system"`},
		{name: "no namespace", obj: object("apps/v1", "Deployment", "", "inf-a", labels), wantErr: `namespace ""`},
		{name: "deployment with the wrong group", obj: object("extensions/v1beta1", "Deployment", ns, "inf-a", labels), wantErr: `apiVersion "extensions/v1beta1", want "apps/v1"`},
		{name: "service with a group", obj: object("apps/v1", "Service", ns, "inf-a", labels), wantErr: `want "v1"`},
		{name: "no name", obj: object("apps/v1", "Deployment", ns, "", labels), wantErr: "no metadata.name"},
		{name: "no managed label", obj: object("apps/v1", "Deployment", ns, "inf-a", nil), wantErr: "lacks the label hub.local/managed=true"},
		{name: "managed label false", obj: object("v1", "Service", ns, "inf-a", map[string]string{LabelManaged: "false"}), wantErr: "lacks the label"},
		{name: "not json", raw: `{"kind":`, wantErr: "decode"},
		{name: "no kind", raw: `{"apiVersion":"v1","metadata":{"name":"x","namespace":"hub-workloads"}}`, wantErr: "decode"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := json.RawMessage(tt.raw)
			if tt.obj != nil {
				data = raw(t, tt.obj)
			}
			obj, err := checkObject(data, ns)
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

func TestApplyServerSide(t *testing.T) {
	c := newFakeDynamic()
	a := NewApplier(c, ns, nil)
	st := desiredState(t, 3, deployment("inf-a", "ep-aaaaaaaaaa"), service("inf-a", "ep-aaaaaaaaaa"))
	require.NoError(t, a.Apply(context.Background(), st))

	// Services are applied before Deployments (spec 13 §4.2 order).
	patches := actionsOf(c, "patch")
	require.Len(t, patches, 2)
	for i, gvr := range []schema.GroupVersionResource{svcGVR, deployGVR} {
		pa := patches[i].(k8stesting.PatchActionImpl)
		require.Equal(t, gvr, pa.GetResource())
		require.Equal(t, ns, pa.GetNamespace())
		require.Equal(t, "inf-a", pa.GetName())
		require.Equal(t, types.ApplyPatchType, pa.GetPatchType())
		require.Equal(t, "hub-agent", pa.GetPatchOptions().FieldManager)
		require.NotNil(t, pa.GetPatchOptions().Force)
		require.True(t, *pa.GetPatchOptions().Force)
		require.JSONEq(t, string(st.Objects[1-i]), string(pa.GetPatch()), "the full object, TypeMeta included")
	}
	require.True(t, exists(t, c, deployGVR, ns, "inf-a"))
	require.True(t, exists(t, c, svcGVR, ns, "inf-a"))

	// The same state again only re-applies: nothing is pruned.
	require.NoError(t, a.Apply(context.Background(), st))
	require.Empty(t, actionsOf(c, "delete"))
}

func TestApplyPrunesOnlyManagedObjects(t *testing.T) {
	c := newFakeDynamic(
		deployment("inf-old", "ep-oooooooooo"),
		service("inf-old", "ep-oooooooooo"),
		object("apps/v1", "Deployment", ns, "not-ours", map[string]string{"app": "x"}),         // no hub label
		object("v1", "Service", ns, "also-not-ours", map[string]string{LabelManaged: "false"}), // label, wrong value
		object("apps/v1", "Deployment", "default", "inf-old", managedLabels("ep-oooooooooo")),  // other namespace
	)
	a := NewApplier(c, ns, nil)
	require.NoError(t, a.Apply(context.Background(), desiredState(t, 4, deployment("inf-a", "ep-aaaaaaaaaa"), service("inf-a", "ep-aaaaaaaaaa"))))

	require.False(t, exists(t, c, deployGVR, ns, "inf-old"), "pruned")
	require.False(t, exists(t, c, svcGVR, ns, "inf-old"), "pruned")
	require.True(t, exists(t, c, deployGVR, ns, "inf-a"))
	require.True(t, exists(t, c, svcGVR, ns, "inf-a"))
	require.True(t, exists(t, c, deployGVR, ns, "not-ours"))
	require.True(t, exists(t, c, svcGVR, ns, "also-not-ours"))
	require.True(t, exists(t, c, deployGVR, "default", "inf-old"))

	for _, act := range actionsOf(c, "list") {
		la := act.(k8stesting.ListActionImpl)
		require.Equal(t, ns, la.GetNamespace())
		require.Equal(t, "hub.local/managed=true", la.GetListRestrictions().Labels.String())
	}
	deletes := actionsOf(c, "delete")
	require.Len(t, deletes, 2)
	for _, act := range deletes {
		da := act.(k8stesting.DeleteActionImpl)
		require.Equal(t, ns, da.GetNamespace())
		require.Equal(t, metav1.DeletePropagationBackground, *da.GetDeleteOptions().PropagationPolicy)
	}
}

func TestApplyEmptyStatePrunesEverythingManaged(t *testing.T) {
	c := newFakeDynamic(deployment("inf-old", "ep-oooooooooo"), service("inf-old", "ep-oooooooooo"))
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), api.DesiredState{Revision: 9, Namespace: ns}))
	require.False(t, exists(t, c, deployGVR, ns, "inf-old"))
	require.False(t, exists(t, c, svcGVR, ns, "inf-old"))
}

// The guard: a ConfigMap or an object in another namespace is never applied,
// the valid objects still are, and nothing is pruned.
func TestApplyRejectsOtherKindsAndNamespaces(t *testing.T) {
	for name, bad := range map[string]*unstructured.Unstructured{
		"configmap":       object("v1", "ConfigMap", ns, "cm", managedLabels("ep-aaaaaaaaaa")),
		"wrong namespace": object("apps/v1", "Deployment", "default", "inf-x", managedLabels("ep-xxxxxxxxxx")),
	} {
		t.Run(name, func(t *testing.T) {
			c := newFakeDynamic(deployment("inf-old", "ep-oooooooooo"))
			err := NewApplier(c, ns, nil).Apply(context.Background(), desiredState(t, 5, bad, deployment("inf-a", "ep-aaaaaaaaaa")))
			require.ErrorContains(t, err, "object 0 rejected")
			require.ErrorContains(t, err, "prune skipped")

			patches := actionsOf(c, "patch")
			require.Len(t, patches, 1, "only the valid object is applied")
			require.Equal(t, "inf-a", patches[0].(k8stesting.PatchActionImpl).GetName())
			require.Equal(t, ns, patches[0].GetNamespace())
			require.Empty(t, actionsOf(c, "delete"))
			require.True(t, exists(t, c, deployGVR, ns, "inf-old"), "not pruned while the state is suspect")
			require.False(t, exists(t, c, deployGVR, "default", "inf-x"))
		})
	}
}

func TestApplyRejectsStateForAnotherNamespace(t *testing.T) {
	c := newFakeDynamic(deployment("inf-old", "ep-oooooooooo"))
	st := desiredState(t, 5, deployment("inf-a", "ep-aaaaaaaaaa"))
	st.Namespace = "default"
	err := NewApplier(c, ns, nil).Apply(context.Background(), st)
	require.ErrorContains(t, err, `namespace "default"`)
	require.Empty(t, c.Actions(), "nothing applied, listed or pruned")
}

func TestApplyRejectsDuplicates(t *testing.T) {
	c := newFakeDynamic()
	err := NewApplier(c, ns, nil).Apply(context.Background(), desiredState(t, 5, deployment("inf-a", "ep-aaaaaaaaaa"), deployment("inf-a", "ep-aaaaaaaaaa")))
	require.ErrorContains(t, err, "Deployment/hub-workloads/inf-a appears twice")
	require.ErrorContains(t, err, "prune skipped")
	require.Len(t, actionsOf(c, "patch"), 1)
}

// One failing object doesn't stop the others or the prune; every error is
// returned.
func TestApplyContinuesAfterErrors(t *testing.T) {
	c := newFakeDynamic(deployment("inf-old", "ep-oooooooooo"))
	c.PrependReactor("patch", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "deployments"}, "inf-a", errors.New("quota"))
	})
	err := NewApplier(c, ns, nil).Apply(context.Background(), desiredState(t, 6,
		deployment("inf-a", "ep-aaaaaaaaaa"), service("inf-a", "ep-aaaaaaaaaa"), service("inf-b", "ep-bbbbbbbbbb")))
	require.ErrorContains(t, err, "apply Deployment/hub-workloads/inf-a")
	require.ErrorContains(t, err, "quota")
	require.True(t, exists(t, c, svcGVR, ns, "inf-a"))
	require.True(t, exists(t, c, svcGVR, ns, "inf-b"))
	require.False(t, exists(t, c, deployGVR, ns, "inf-old"), "prune still runs")
}

func TestPruneErrors(t *testing.T) {
	boom := errors.New("apiserver unreachable")

	c := newFakeDynamic(deployment("inf-old", "ep-oooooooooo"))
	c.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
	err := NewApplier(c, ns, nil).Apply(context.Background(), api.DesiredState{Namespace: ns})
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "list Services")
	require.True(t, exists(t, c, deployGVR, ns, "inf-old"), "no delete without a complete list")

	c = newFakeDynamic(deployment("inf-old", "ep-oooooooooo"), service("inf-old", "ep-oooooooooo"))
	c.PrependReactor("delete", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, boom })
	err = NewApplier(c, ns, nil).Apply(context.Background(), api.DesiredState{Namespace: ns})
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "prune Deployment/hub-workloads/inf-old")
	require.False(t, exists(t, c, svcGVR, ns, "inf-old"), "the other deletes still happen")

	c = newFakeDynamic(deployment("inf-old", "ep-oooooooooo"))
	c.PrependReactor("delete", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "inf-old")
	})
	require.NoError(t, NewApplier(c, ns, nil).Apply(context.Background(), api.DesiredState{Namespace: ns}), "already gone is fine")
}

func TestListManagedSkipsTerminatingAndPages(t *testing.T) {
	c := newFakeDynamic()
	var conts []string
	c.PrependReactor("list", "deployments", func(a k8stesting.Action) (bool, runtime.Object, error) {
		opts := a.(k8stesting.ListActionImpl).ListOptions
		conts = append(conts, opts.Continue)
		require.Equal(t, int64(listPageSize), opts.Limit)
		list := &unstructured.UnstructuredList{}
		if opts.Continue == "" {
			gone := deployment("inf-gone", "ep-gggggggggg")
			now := metav1.Now()
			gone.SetDeletionTimestamp(&now)
			list.Items = []unstructured.Unstructured{*deployment("inf-a", "ep-aaaaaaaaaa"), *gone}
			list.SetContinue("page-2")
		} else {
			stray := object("apps/v1", "Deployment", "default", "inf-stray", managedLabels("ep-ssssssssss"))
			list.Items = []unstructured.Unstructured{*deployment("inf-b", "ep-bbbbbbbbbb"), *stray}
		}
		return true, list, nil
	})
	got, err := NewApplier(c, ns, nil).listManaged(context.Background(), ns, []string{"Deployment"})
	require.NoError(t, err)
	require.Equal(t, []objRef{{"Deployment", ns, "inf-a"}, {"Deployment", ns, "inf-b"}}, got)
	require.Equal(t, []string{"", "page-2"}, conts)
}

func TestEndpointIDs(t *testing.T) {
	st := desiredState(t, 1, deployment("inf-b", "ep-bbbbbbbbbb"), service("inf-b", "ep-bbbbbbbbbb"),
		deployment("inf-a", "ep-aaaaaaaaaa"), object("v1", "Service", ns, "x", nil))
	st.Objects = append(st.Objects, json.RawMessage(`not json`))
	require.Equal(t, []string{"ep-aaaaaaaaaa", "ep-bbbbbbbbbb"}, endpointIDs(st))
	require.Empty(t, endpointIDs(api.DesiredState{}))
}
