package sync

import (
	"encoding/json"
	"testing"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

const ns = "hub-workloads"

var (
	deployGVR = kinds["Deployment"].gvr
	svcGVR    = kinds["Service"].gvr
)

func managedLabels(endpointID string) map[string]string {
	return map[string]string{
		LabelManaged:                   "true",
		LabelEndpointID:                endpointID,
		"app.kubernetes.io/managed-by": "hub",
	}
}

// object builds an unstructured object; labels may be nil.
func object(apiVersion, kind, namespace, name string, labels map[string]string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion(apiVersion)
	u.SetKind(kind)
	u.SetNamespace(namespace)
	u.SetName(name)
	if labels != nil {
		u.SetLabels(labels)
	}
	return u
}

// deployment and service are what the hub renders for an endpoint (spec 09
// §8.2), trimmed to what the agent looks at.
func deployment(name, endpointID string) *unstructured.Unstructured {
	u := object("apps/v1", "Deployment", ns, name, managedLabels(endpointID))
	_ = unstructured.SetNestedField(u.Object, int64(1), "spec", "replicas")
	return u
}

func service(name, endpointID string) *unstructured.Unstructured {
	u := object("v1", "Service", ns, name, managedLabels(endpointID))
	_ = unstructured.SetNestedField(u.Object, "ClusterIP", "spec", "type")
	return u
}

func raw(t *testing.T, u *unstructured.Unstructured) json.RawMessage {
	t.Helper()
	data, err := u.MarshalJSON()
	require.NoError(t, err)
	return data
}

func desiredState(t *testing.T, rev int64, objs ...*unstructured.Unstructured) api.DesiredState {
	st := api.DesiredState{Revision: rev, Namespace: ns, Objects: []json.RawMessage{}}
	for _, o := range objs {
		st.Objects = append(st.Objects, raw(t, o))
	}
	return st
}

// newFakeDynamic is a fake dynamic client that knows every kind the agent
// applies (and pods) and treats a server-side apply patch as create-or-replace, which
// is enough to check what the agent sends. (The stock fake can't apply to an
// object that doesn't exist yet.)
func newFakeDynamic(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	listKinds := map[schema.GroupVersionResource]string{podsGVR: "PodList"}
	for k, v := range kinds {
		listKinds[v.gvr] = k + "List"
	}
	c := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, objs...)
	c.PrependReactor("patch", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pa := a.(k8stesting.PatchActionImpl)
		if pa.GetPatchType() != types.ApplyPatchType {
			return false, nil, nil
		}
		obj := &unstructured.Unstructured{}
		if err := obj.UnmarshalJSON(pa.GetPatch()); err != nil {
			return true, nil, err
		}
		tr, gvr, namespace := c.Tracker(), pa.GetResource(), pa.GetNamespace()
		if _, err := tr.Get(gvr, namespace, pa.GetName()); apierrors.IsNotFound(err) {
			return true, obj, tr.Create(gvr, obj, namespace)
		}
		return true, obj, tr.Update(gvr, obj, namespace)
	})
	return c
}

// exists reports whether the fake cluster has the object.
func exists(t *testing.T, c *dynamicfake.FakeDynamicClient, gvr schema.GroupVersionResource, namespace, name string) bool {
	t.Helper()
	_, err := c.Tracker().Get(gvr, namespace, name)
	if apierrors.IsNotFound(err) {
		return false
	}
	require.NoError(t, err)
	return true
}

// actionsOf returns the recorded actions with this verb.
func actionsOf(c *dynamicfake.FakeDynamicClient, verb string) []k8stesting.Action {
	var out []k8stesting.Action
	for _, a := range c.Actions() {
		if a.GetVerb() == verb {
			out = append(out, a)
		}
	}
	return out
}

// checkObject runs the guard of an old-style desired state (the workloads
// namespace only).
func checkObject(raw json.RawMessage, workloads string) (*unstructured.Unstructured, error) {
	g, err := newGuard(workloads, nil)
	if err != nil {
		return nil, err
	}
	return g.check(raw)
}
