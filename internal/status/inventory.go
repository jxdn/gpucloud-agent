package status

import (
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// GPU Feature Discovery node labels (spec 13 §4.1). All values are strings.
const (
	LabelGPUProduct         = "nvidia.com/gpu.product"
	LabelGPUMemory          = "nvidia.com/gpu.memory"
	LabelGPUFamily          = "nvidia.com/gpu.family"
	LabelGPUComputeMajor    = "nvidia.com/gpu.compute.major"
	LabelGPUComputeMinor    = "nvidia.com/gpu.compute.minor"
	LabelCUDARuntimeMajor   = "nvidia.com/cuda.runtime-version.major"
	LabelCUDARuntimeMinor   = "nvidia.com/cuda.runtime-version.minor"
	LabelCUDARuntimeMajorV1 = "nvidia.com/cuda.runtime.major" // deprecated
	LabelCUDARuntimeMinorV1 = "nvidia.com/cuda.runtime.minor" // deprecated
	LabelDriverVersionFull  = "nvidia.com/cuda.driver-version.full"
	LabelDriverMajorV1      = "nvidia.com/cuda.driver.major" // deprecated; the driver, not CUDA
	LabelDriverMinorV1      = "nvidia.com/cuda.driver.minor" // deprecated
	LabelDriverRevV1        = "nvidia.com/cuda.driver.rev"   // deprecated
	LabelGPUSharing         = "nvidia.com/gpu.sharing-strategy"
	LabelGPUReplicas        = "nvidia.com/gpu.replicas"
)

// labelInt returns the integer value of label key, or 0 when it is missing
// or not a non-negative integer. GFD writes plain decimal strings.
func labelInt(labels map[string]string, key string) int {
	v, err := strconv.Atoi(strings.TrimSpace(labels[key]))
	if err != nil || v < 0 {
		return 0
	}
	return v
}

// cudaVersion returns the highest CUDA version the node's driver supports:
// cuda.runtime-version.major/minor, else the deprecated cuda.runtime.*.
// Never cuda.driver.*: in GFD that is the driver version (e.g. 550).
// A pair is used only when its major label is present.
func cudaVersion(labels map[string]string) (major, minor int) {
	if _, ok := labels[LabelCUDARuntimeMajor]; ok {
		return labelInt(labels, LabelCUDARuntimeMajor), labelInt(labels, LabelCUDARuntimeMinor)
	}
	return labelInt(labels, LabelCUDARuntimeMajorV1), labelInt(labels, LabelCUDARuntimeMinorV1)
}

// driverVersion returns cuda.driver-version.full, else the deprecated
// cuda.driver.major, .minor and .rev joined with dots (an empty rev is
// skipped), else "".
func driverVersion(labels map[string]string) string {
	if v := strings.TrimSpace(labels[LabelDriverVersionFull]); v != "" {
		return v
	}
	major := strings.TrimSpace(labels[LabelDriverMajorV1])
	if major == "" {
		return ""
	}
	parts := []string{major}
	for _, k := range []string{LabelDriverMinorV1, LabelDriverRevV1} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			parts = append(parts, v)
		}
	}
	return strings.Join(parts, ".")
}

// podGPURequest returns the pod's effective nvidia.com/gpu request, as the
// scheduler counts it: the larger of the effective init request and the sum
// over app containers, where restartable (sidecar) init containers add to
// both (KEP-753).
//
// The effective init request is the maximum, over init containers in order,
// of that container's request plus the sidecars listed before it; a sidecar
// counts itself too. Per container the request is used, or the limit when the
// request is unset (Kubernetes defaults an extended resource's request to its
// limit).
func podGPURequest(p *corev1.Pod) int64 {
	var initMax, sidecars int64
	for i := range p.Spec.InitContainers {
		c := &p.Spec.InitContainers[i]
		r := containerGPUs(c)
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			sidecars += r
			initMax = max(initMax, sidecars)
			continue
		}
		initMax = max(initMax, r+sidecars)
	}
	app := sidecars
	for i := range p.Spec.Containers {
		app += containerGPUs(&p.Spec.Containers[i])
	}
	return max(initMax, app)
}

// containerGPUs returns the container's nvidia.com/gpu request, or its limit
// if no request is set; 0 when neither is (or the value is negative).
func containerGPUs(c *corev1.Container) int64 {
	q, ok := c.Resources.Requests[GPUResource]
	if !ok {
		q, ok = c.Resources.Limits[GPUResource]
	}
	if !ok {
		return 0
	}
	return max(q.Value(), 0)
}
