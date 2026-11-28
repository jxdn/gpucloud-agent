// Package status collects facts about the cluster and reports them to the hub
// (spec 09 §9.3).
package status

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jxdn/gpucloud-api/api"
	"github.com/jxdn/gpucloud-api/ids"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	agentsync "github.com/jxdn/gpucloud-agent/internal/sync"
)

// GPUResource is the extended resource summed into gpuAllocatable.
const GPUResource corev1.ResourceName = "nvidia.com/gpu"

// pageSize bounds each list call on big clusters.
const pageSize = 500

// managedSelector selects the objects the hub rendered (spec 09 §8.2): the
// Deployments and their pods.
const managedSelector = agentsync.LabelManaged + "=true"

// SyncState is what the apply loop last did; *sync.Poller implements it.
type SyncState interface {
	State() agentsync.State
}

// Collector reads cluster facts from the Kubernetes API.
type Collector struct {
	client       kubernetes.Interface
	namespace    string // HUB_WORKLOADS_NAMESPACE
	agentVersion string
	sync         SyncState        // nil until WithSync
	now          func() time.Time // the clock for Compute; tests replace it
}

// NewCollector returns a Collector that looks for the hub's workloads in
// namespace (HUB_WORKLOADS_NAMESPACE). agentVersion goes into every report.
func NewCollector(client kubernetes.Interface, namespace, agentVersion string) *Collector {
	return &Collector{client: client, namespace: namespace, agentVersion: agentVersion, now: time.Now}
}

// WithSync makes every report carry the apply loop's applied revision and
// apply error, and the status of each endpoint in the last applied desired
// state (spec 09 §9.3). It returns c; call it before Collect is used.
func (c *Collector) WithSync(s SyncState) *Collector {
	c.sync = s
	return c
}

// Collect returns the agent's status (spec 09 §9.3): Kubernetes version
// (discovery), node count, the sum of allocatable nvidia.com/gpu, the
// endpoint IDs of the managed Deployments still in the workloads namespace
// and, with WithSync, the applied revision, the apply error and the status of
// each endpoint in the last applied desired state (Compute).
//
// Any failed list fails the whole report: an empty presentEndpointIds would
// tell the hub that endpoints being deleted are gone.
func (c *Collector) Collect(ctx context.Context) (api.AgentStatus, error) {
	v, err := c.client.Discovery().ServerVersionWithContext(ctx)
	if err != nil {
		return api.AgentStatus{}, fmt.Errorf("status: server version: %w", err)
	}
	nodes, gpus, err := c.countNodes(ctx)
	if err != nil {
		return api.AgentStatus{}, err
	}
	st := api.AgentStatus{
		AgentVersion:       c.agentVersion,
		KubernetesVersion:  v.GitVersion,
		NodeCount:          nodes,
		GPUAllocatable:     gpus,
		Endpoints:          []api.EndpointStatus{},
		PresentEndpointIDs: []string{},
	}
	// Read the sync state before listing: the list then shows at least what
	// the applied revision pruned, so the hub never sees an applied revision
	// newer than the objects it is told about.
	var sync agentsync.State
	if c.sync != nil {
		sync = c.sync.State()
		st.AppliedRevision, st.ApplyError = sync.AppliedRevision, sync.ApplyError
	}
	deps, err := c.deployments(ctx)
	if err != nil {
		return api.AgentStatus{}, err
	}
	for id := range deps {
		st.PresentEndpointIDs = append(st.PresentEndpointIDs, id)
	}
	sort.Strings(st.PresentEndpointIDs)

	if len(sync.EndpointIDs) == 0 {
		return st, nil
	}
	pods, err := c.pods(ctx)
	if err != nil {
		return api.AgentStatus{}, err
	}
	now := c.now()
	for _, id := range sync.EndpointIDs {
		st.Endpoints = append(st.Endpoints, Compute(id, deps[id], pods[id], now))
	}
	return st, nil
}

// deployments lists the managed Deployments in the workloads namespace by
// endpoint ID. Objects without a well-formed endpoint ID label aren't
// endpoints and are skipped; if two carry the same ID, the first by name wins.
func (c *Collector) deployments(ctx context.Context) (map[string]*appsv1.Deployment, error) {
	out := map[string]*appsv1.Deployment{}
	opts := metav1.ListOptions{LabelSelector: managedSelector, Limit: pageSize}
	for {
		list, err := c.client.AppsV1().Deployments(c.namespace).List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list deployments: %w", err)
		}
		sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
		for i := range list.Items {
			d := &list.Items[i]
			id := d.Labels[agentsync.LabelEndpointID]
			if _, dup := out[id]; ids.IsEndpointID(id) && !dup {
				out[id] = d
			}
		}
		if list.Continue == "" {
			return out, nil
		}
		opts.Continue = list.Continue
	}
}

// pods lists the managed pods in the workloads namespace by endpoint ID (the
// Deployment's selector, spec 09 §8.2).
func (c *Collector) pods(ctx context.Context) (map[string][]corev1.Pod, error) {
	out := map[string][]corev1.Pod{}
	opts := metav1.ListOptions{LabelSelector: managedSelector, Limit: pageSize}
	for {
		list, err := c.client.CoreV1().Pods(c.namespace).List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("status: list pods: %w", err)
		}
		for _, p := range list.Items {
			if id := p.Labels[agentsync.LabelEndpointID]; id != "" {
				out[id] = append(out[id], p)
			}
		}
		if list.Continue == "" {
			return out, nil
		}
		opts.Continue = list.Continue
	}
}

// countNodes lists nodes page by page and sums their allocatable GPUs.
func (c *Collector) countNodes(ctx context.Context) (nodes, gpus int, err error) {
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		list, err := c.client.CoreV1().Nodes().List(ctx, opts)
		if err != nil {
			return 0, 0, fmt.Errorf("status: list nodes: %w", err)
		}
		for i := range list.Items {
			nodes++
			gpus += NodeGPUs(&list.Items[i])
		}
		if list.Continue == "" {
			return nodes, gpus, nil
		}
		opts.Continue = list.Continue
	}
}

// NodeGPUs returns the node's allocatable nvidia.com/gpu, or 0.
func NodeGPUs(n *corev1.Node) int {
	q, ok := n.Status.Allocatable[GPUResource]
	if !ok {
		return 0
	}
	v := q.Value() // GPUs are whole numbers; Value rounds a fraction up
	if v < 0 {
		return 0
	}
	return int(v)
}
