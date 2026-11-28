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
)

// GPUResource is the extended resource summed into gpuAllocatable.
const GPUResource corev1.ResourceName = "nvidia.com/gpu"

// nodePageSize bounds each node list call on big clusters.
const nodePageSize = 500

// Collector reads cluster facts from the Kubernetes API.
type Collector struct {
	client       kubernetes.Interface
	agentVersion string
}

// NewCollector returns a Collector. agentVersion goes into every report.
func NewCollector(client kubernetes.Interface, agentVersion string) *Collector {
	return &Collector{client: client, agentVersion: agentVersion}
}

// Collect returns the agent's status: Kubernetes version (discovery), node
// count and the sum of allocatable nvidia.com/gpu. Endpoints and the applied
// revision stay empty until the apply loop exists (T14, T15).
func (c *Collector) Collect(ctx context.Context) (api.AgentStatus, error) {
	v, err := c.client.Discovery().ServerVersionWithContext(ctx)
	if err != nil {
		return api.AgentStatus{}, fmt.Errorf("status: server version: %w", err)
	}
	nodes, gpus, err := c.countNodes(ctx)
	if err != nil {
		return api.AgentStatus{}, err
	}
	return api.AgentStatus{
		AgentVersion:       c.agentVersion,
		KubernetesVersion:  v.GitVersion,
		NodeCount:          nodes,
		GPUAllocatable:     gpus,
		Endpoints:          []api.EndpointStatus{},
		PresentEndpointIDs: []string{},
	}, nil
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
