package status

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"

	agentsync "github.com/jxdn/gpucloud-agent/internal/sync"
)

// podsCheckTTL is how long a podsSupported answer is reused.
const podsCheckTTL = 5 * time.Minute

// Report caps (api.AgentStatus.Validate). Nodes and StorageClasses over the
// cap are cut, sorted by name, with a warning: they only feed offers. Pod
// lists are never cut: a partial presentPodIds or presentNamespaces would
// make the hub drop tombstones, so over the cap the report fails. Variables
// so tests can lower them.
var (
	maxNodes          = api.MaxStatusNodes
	maxStorageClasses = api.MaxStatusStorageClasses
	maxPods           = api.MaxStatusPods
)

// nodeLocalProvisioners are provisioners whose volumes live on one node
// (spec 13 §4.1). A hint for the offer card and the Pending message.
var nodeLocalProvisioners = map[string]bool{
	"rancher.io/local-path":        true,
	"openebs.io/local":             true,
	"local.csi.openebs.io":         true,
	"topolvm.io":                   true,
	"kubernetes.io/no-provisioner": true,
	"lvm.csi.metal-stack.io":       true,
}

// Default StorageClass annotations (GA and the older beta one).
const (
	annotationDefaultClass     = "storageclass.kubernetes.io/is-default-class"
	annotationDefaultClassBeta = "storageclass.beta.kubernetes.io/is-default-class"
)

// livePodsSelector selects the pods that hold node resources.
var livePodsSelector = fields.AndSelectors(
	fields.OneTermNotEqualSelector("status.phase", string(corev1.PodSucceeded)),
	fields.OneTermNotEqualSelector("status.phase", string(corev1.PodFailed)),
).String()

// podsCheck caches the podsSupported answer.
type podsCheck struct {
	mu    sync.Mutex
	value bool
	at    time.Time // zero: never checked
}

// podsSupported reports whether the agent's RBAC has the pods rules of the
// current install manifest (spec 13 §4.3): SelfSubjectAccessReviews for
// "create namespaces" and "bind clusterroles/hub-pod-user" both pass. The
// answer is reused for 5 minutes. An SSAR error counts as false, with a log
// line; it never fails the report.
func (c *Collector) podsSupported(ctx context.Context) bool {
	c.podsChk.mu.Lock()
	defer c.podsChk.mu.Unlock()
	now := c.now()
	if !c.podsChk.at.IsZero() && now.Sub(c.podsChk.at) < podsCheckTTL {
		return c.podsChk.value
	}
	ok := true
	for _, ra := range []authv1.ResourceAttributes{
		{Verb: "create", Resource: "namespaces"},
		{Verb: "bind", Group: "rbac.authorization.k8s.io", Resource: "clusterroles", Name: agentsync.PodUserRole},
	} {
		r, err := c.client.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx,
			&authv1.SelfSubjectAccessReview{Spec: authv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &ra}}, metav1.CreateOptions{})
		if err != nil {
			c.log.Warn("pods check failed: reporting podsSupported=false", slog.String("verb", ra.Verb),
				slog.String("resource", ra.Resource), slog.Any("error", err))
			ok = false
			break
		}
		if !r.Status.Allowed {
			if c.podsChk.value || c.podsChk.at.IsZero() {
				c.log.Info("GPU pods need the current install manifest: re-apply install.yaml (podsSupported=false)",
					slog.String("missing", ra.Verb+" "+ra.Resource))
			}
			ok = false
			break
		}
	}
	c.podsChk.value, c.podsChk.at = ok, now
	return ok
}

// nodeInventory describes one node for the hub's offers (spec 13 §4.1): the
// raw GPU Feature Discovery labels, allocatable resources and the GPUs that
// live pods request on it. A node without the product label or without
// allocatable GPUs gets no GPU fields; bad integers leave a field 0.
func nodeInventory(n *corev1.Node, allocated int) api.NodeInventory {
	inv := api.NodeInventory{
		Name:                   n.Name,
		Ready:                  nodeReady(n),
		Unschedulable:          n.Spec.Unschedulable,
		GPUAllocatable:         NodeGPUs(n),
		GPUAllocated:           allocated,
		CPUAllocatableMilli:    max(n.Status.Allocatable.Cpu().MilliValue(), 0),
		MemoryAllocatableBytes: max(n.Status.Allocatable.Memory().Value(), 0),
	}
	l := n.Labels
	product := l[LabelGPUProduct]
	if product == "" || inv.GPUAllocatable == 0 {
		return inv
	}
	inv.GPUProduct = product
	inv.GPUMemoryMiB = labelInt(l, LabelGPUMemory)
	inv.GPUFamily = l[LabelGPUFamily]
	inv.ComputeMajor, inv.ComputeMinor = labelInt(l, LabelGPUComputeMajor), labelInt(l, LabelGPUComputeMinor)
	inv.CUDAMajor, inv.CUDAMinor = cudaVersion(l)
	inv.DriverVersion = driverVersion(l)
	inv.SharingStrategy = l[LabelGPUSharing]
	inv.GPUReplicas = labelInt(l, LabelGPUReplicas)
	return inv
}

func nodeReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// allocatedGPUs lists the cluster's live pods once (paged) and sums their
// effective nvidia.com/gpu requests per node. Pods not yet scheduled, and
// Succeeded or Failed ones, hold no GPU.
func (c *Collector) allocatedGPUs(ctx context.Context) (map[string]int, error) {
	out := map[string]int{}
	opts := metav1.ListOptions{FieldSelector: livePodsSelector, Limit: pageSize}
	for {
		list, err := c.client.CoreV1().Pods("").List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list pods for GPU allocation: %w", err)
		}
		for i := range list.Items {
			p := &list.Items[i]
			if p.Spec.NodeName == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			out[p.Spec.NodeName] += int(podGPURequest(p))
		}
		if list.Continue == "" {
			return out, nil
		}
		opts.Continue = list.Continue
	}
}

// storageClasses lists the cluster's StorageClasses, sorted by name.
func (c *Collector) storageClasses(ctx context.Context) ([]api.StorageClassInfo, error) {
	var out []api.StorageClassInfo
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		list, err := c.client.StorageV1().StorageClasses().List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list storageclasses: %w", err)
		}
		for i := range list.Items {
			out = append(out, storageClassInfo(&list.Items[i]))
		}
		if list.Continue == "" {
			break
		}
		opts.Continue = list.Continue
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func storageClassInfo(sc *storagev1.StorageClass) api.StorageClassInfo {
	info := api.StorageClassInfo{
		Name:        sc.Name,
		Provisioner: sc.Provisioner,
		Default:     sc.Annotations[annotationDefaultClass] == "true" || sc.Annotations[annotationDefaultClassBeta] == "true",
		NodeLocal:   nodeLocalProvisioners[sc.Provisioner],
	}
	if sc.VolumeBindingMode != nil {
		info.VolumeBindingMode = string(*sc.VolumeBindingMode)
	}
	if sc.AllowVolumeExpansion != nil {
		info.AllowVolumeExpansion = *sc.AllowVolumeExpansion
	}
	return info
}

// managedPodObjects are the hub's GPU pod objects found in pods namespaces.
type managedPodObjects struct {
	namespaces []string                                 // managed hub-u-* namespaces, Terminating included, sorted
	sts        map[string]*appsv1.StatefulSet           // by namespace/podID
	pvcs       map[string]*corev1.PersistentVolumeClaim // by namespace/name
	podIDs     map[string]bool                          // hub.local/pod-id of managed StatefulSets and PVCs
}

func key(namespace, name string) string { return namespace + "/" + name }

// podObjects lists managed namespaces, StatefulSets and PVCs cluster-wide
// and keeps those in pods namespaces with a valid pod ID.
func (c *Collector) podObjects(ctx context.Context) (*managedPodObjects, error) {
	m := &managedPodObjects{sts: map[string]*appsv1.StatefulSet{}, pvcs: map[string]*corev1.PersistentVolumeClaim{}, podIDs: map[string]bool{}}
	opts := metav1.ListOptions{LabelSelector: managedSelector, Limit: pageSize}
	for {
		list, err := c.client.CoreV1().Namespaces().List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list namespaces: %w", err)
		}
		for _, n := range list.Items {
			if ids.IsPodNamespace(n.Name) && n.Labels[agentsync.LabelManaged] == "true" {
				m.namespaces = append(m.namespaces, n.Name)
			}
		}
		if list.Continue == "" {
			break
		}
		opts.Continue = list.Continue
	}
	sort.Strings(m.namespaces)

	opts = metav1.ListOptions{LabelSelector: managedSelector, Limit: pageSize}
	for {
		list, err := c.client.AppsV1().StatefulSets("").List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list statefulsets: %w", err)
		}
		for i := range list.Items {
			s := &list.Items[i]
			id := s.Labels[agentsync.LabelPodID]
			if ids.IsPodNamespace(s.Namespace) && ids.IsPodID(id) {
				m.podIDs[id] = true
				if s.Name == id {
					m.sts[key(s.Namespace, id)] = s
				}
			}
		}
		if list.Continue == "" {
			break
		}
		opts.Continue = list.Continue
	}

	opts = metav1.ListOptions{LabelSelector: managedSelector, Limit: pageSize}
	for {
		list, err := c.client.CoreV1().PersistentVolumeClaims("").List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list persistentvolumeclaims: %w", err)
		}
		for i := range list.Items {
			p := &list.Items[i]
			id := p.Labels[agentsync.LabelPodID]
			if ids.IsPodNamespace(p.Namespace) && ids.IsPodID(id) {
				m.podIDs[id] = true
				m.pvcs[key(p.Namespace, p.Name)] = p
			}
		}
		if list.Continue == "" {
			return m, nil
		}
		opts.Continue = list.Continue
	}
}

// gpuPods lists the Kubernetes pods of GPU pods cluster-wide, by namespace/name.
func (c *Collector) gpuPods(ctx context.Context) (map[string]*corev1.Pod, error) {
	out := map[string]*corev1.Pod{}
	opts := metav1.ListOptions{LabelSelector: managedSelector + "," + agentsync.LabelPodID, Limit: pageSize}
	for {
		list, err := c.client.CoreV1().Pods("").List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list GPU pods: %w", err)
		}
		for i := range list.Items {
			p := &list.Items[i]
			if ids.IsPodNamespace(p.Namespace) {
				out[key(p.Namespace, p.Name)] = p
			}
		}
		if list.Continue == "" {
			return out, nil
		}
		opts.Continue = list.Continue
	}
}

// pvcEvents returns the events of one PVC. Errors are logged and give no
// events: the message is then less precise, but the report goes on.
func (c *Collector) pvcEvents(ctx context.Context, namespace, name string) []corev1.Event {
	sel := fields.AndSelectors(
		fields.OneTermEqualSelector("involvedObject.kind", "PersistentVolumeClaim"),
		fields.OneTermEqualSelector("involvedObject.name", name),
	).String()
	list, err := c.client.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{FieldSelector: sel, Limit: pageSize})
	if err != nil {
		c.log.Warn("list PVC events", slog.String("namespace", namespace), slog.String("pvc", name), slog.Any("error", err))
		return nil
	}
	out := list.Items[:0]
	for _, e := range list.Items {
		if e.InvolvedObject.Kind == "PersistentVolumeClaim" && e.InvolvedObject.Name == name {
			out = append(out, e)
		}
	}
	return out
}

// collectPods fills the GPU pod fields of st (spec 13 §4.1, §4.4): nodes
// with GPU allocation, StorageClasses, present pod IDs and namespaces, and
// the status of every pod in the applied desired state. Any failed list
// fails the whole report: partial lists would make the hub drop tombstones
// or mark pods gone.
func (c *Collector) collectPods(ctx context.Context, st *api.AgentStatus, nodes []corev1.Node, pods []agentsync.PodRef) error {
	allocated, err := c.allocatedGPUs(ctx)
	if err != nil {
		return err
	}
	st.Nodes = make([]api.NodeInventory, 0, len(nodes))
	for i := range nodes {
		st.Nodes = append(st.Nodes, nodeInventory(&nodes[i], allocated[nodes[i].Name]))
	}
	sort.Slice(st.Nodes, func(i, j int) bool { return st.Nodes[i].Name < st.Nodes[j].Name })
	if len(st.Nodes) > maxNodes {
		c.log.Warn("too many nodes for one report: the rest are left out of GPU offers",
			slog.Int("nodes", len(st.Nodes)), slog.Int("reported", maxNodes))
		st.Nodes = st.Nodes[:maxNodes]
	}
	if st.StorageClasses, err = c.storageClasses(ctx); err != nil {
		return err
	}
	if len(st.StorageClasses) > maxStorageClasses {
		c.log.Warn("too many StorageClasses for one report: the rest are left out",
			slog.Int("storageclasses", len(st.StorageClasses)), slog.Int("reported", maxStorageClasses))
		st.StorageClasses = st.StorageClasses[:maxStorageClasses]
	}
	objs, err := c.podObjects(ctx)
	if err != nil {
		return err
	}
	st.PresentNamespaces = objs.namespaces
	for id := range objs.podIDs {
		st.PresentPodIDs = append(st.PresentPodIDs, id)
	}
	sort.Strings(st.PresentPodIDs)
	if n := max(len(st.PresentPodIDs), len(st.PresentNamespaces), len(pods)); n > maxPods {
		return fmt.Errorf("status: %d GPU pods or pods namespaces, over the report's limit of %d: not reporting a partial list", n, maxPods)
	}

	if len(pods) == 0 {
		return nil
	}
	live, err := c.gpuPods(ctx)
	if err != nil {
		return err
	}
	now := c.now()
	for _, ref := range pods {
		in := PodInputs{
			ID:              ref.ID,
			DesiredReplicas: ref.Replicas,
			StatefulSet:     objs.sts[key(ref.Namespace, ref.ID)],
			Pod:             live[key(ref.Namespace, ref.ID+"-0")],
			PVC:             objs.pvcs[key(ref.Namespace, ref.ID+"-data")],
		}
		if NeedsPVCEvents(in, now) {
			in.PVCEvents = c.pvcEvents(ctx, ref.Namespace, ref.ID+"-data")
		}
		st.Pods = append(st.Pods, ComputePod(in, now))
	}
	return nil
}
