// Package status collects facts about the cluster and reports them to the hub
// (spec 09 §9.3).
package status

import (
	"context"
	"fmt"

	"github.com/jxdn/gpucloud-api/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	agentsync "github.com/jxdn/gpucloud-agent/internal/sync"
)

// GPUResource is the extended resource summed into gpuAllocatable.
const GPUResource corev1.ResourceName = "nvidia.com/gpu"

// nodePageSize bounds each node list call on big clusters.
const nodePageSize = 500

// SyncState is what the apply loop last did; *sync.Poller implements it.
type SyncState interface {
	State() agentsync.State
}

// Collector reads cluster facts from the Kubernetes API.
type Collector struct {
	client       kubernetes.Interface
	agentVersion string
	sync         SyncState // nil until WithSync
}

// NewCollector returns a Collector. agentVersion goes into every report.
func NewCollector(client kubernetes.Interface, agentVersion string) *Collector {
	return &Collector{client: client, agentVersion: agentVersion}
}

// WithSync makes every report carry the apply loop's applied revision and
// apply error (spec 09 §9.3). It returns c; call it before Collect is used.
func (c *Collector) WithSync(s SyncState) *Collector {
	c.sync = s
	return c
}

// Collect returns the agent's status: Kubernetes version (discovery), node
// count, the sum of allocatable nvidia.com/gpu and, with WithSync, the
// applied revision and apply error. Endpoints stay empty until T15.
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
	if c.sync != nil {
		s := c.sync.State()
		st.AppliedRevision, st.ApplyError = s.AppliedRevision, s.ApplyError
	}
	return st, nil
}

// countNodes lists nodes page by page and sums their allocatable GPUs.
func (c *Collector) countNodes(ctx context.Context) (nodes, gpus int, err error) {
	opts := metav1.ListOptions{Limit: nodePageSize}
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
