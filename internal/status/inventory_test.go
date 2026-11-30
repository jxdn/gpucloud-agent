package status

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestCUDAVersion(t *testing.T) {
	tests := []struct {
		name         string
		labels       map[string]string
		major, minor int
	}{
		{"runtime-version", map[string]string{LabelCUDARuntimeMajor: "12", LabelCUDARuntimeMinor: "8"}, 12, 8},
		{"deprecated runtime", map[string]string{LabelCUDARuntimeMajorV1: "12", LabelCUDARuntimeMinorV1: "4"}, 12, 4},
		{"new wins over deprecated", map[string]string{
			LabelCUDARuntimeMajor: "12", LabelCUDARuntimeMinor: "10",
			LabelCUDARuntimeMajorV1: "11", LabelCUDARuntimeMinorV1: "8"}, 12, 10},
		{"driver labels are never CUDA", map[string]string{LabelDriverMajorV1: "550", LabelDriverMinorV1: "54"}, 0, 0},
		{"missing", nil, 0, 0},
		{"bad ints", map[string]string{LabelCUDARuntimeMajor: "twelve", LabelCUDARuntimeMinor: "-1"}, 0, 0},
		{"major only", map[string]string{LabelCUDARuntimeMajor: "12"}, 12, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			major, minor := cudaVersion(tt.labels)
			require.Equal(t, [2]int{tt.major, tt.minor}, [2]int{major, minor})
		})
	}
}

func TestDriverVersion(t *testing.T) {
	tests := []struct {
		name   string
		labels map[string]string
		want   string
	}{
		{"full", map[string]string{LabelDriverVersionFull: "570.124.06", LabelDriverMajorV1: "1"}, "570.124.06"},
		{"deprecated parts", map[string]string{LabelDriverMajorV1: "550", LabelDriverMinorV1: "54", LabelDriverRevV1: "15"}, "550.54.15"},
		{"empty rev skipped", map[string]string{LabelDriverMajorV1: "550", LabelDriverMinorV1: "127", LabelDriverRevV1: ""}, "550.127"},
		{"missing", nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, driverVersion(tt.labels))
		})
	}
}

func TestLabelInt(t *testing.T) {
	l := map[string]string{"a": "81559", "b": "x", "c": "-3", "d": " 7 ", "e": "1.5"}
	require.Equal(t, 81559, labelInt(l, "a"))
	require.Zero(t, labelInt(l, "b"))
	require.Zero(t, labelInt(l, "c"))
	require.Equal(t, 7, labelInt(l, "d"))
	require.Zero(t, labelInt(l, "e"))
	require.Zero(t, labelInt(l, "missing"))
}

func gpuContainer(name string, req, lim string) corev1.Container {
	c := corev1.Container{Name: name}
	if req != "" {
		c.Resources.Requests = corev1.ResourceList{GPUResource: resource.MustParse(req)}
	}
	if lim != "" {
		c.Resources.Limits = corev1.ResourceList{GPUResource: resource.MustParse(lim)}
	}
	return c
}

func sidecar(c corev1.Container) corev1.Container {
	always := corev1.ContainerRestartPolicyAlways
	c.RestartPolicy = &always
	return c
}

func TestPodGPURequest(t *testing.T) {
	tests := []struct {
		name       string
		init, apps []corev1.Container
		want       int64
	}{
		{name: "no GPU", apps: []corev1.Container{{Name: "main"}}},
		{name: "plain", apps: []corev1.Container{gpuContainer("main", "2", "2")}, want: 2},
		{name: "limit only", apps: []corev1.Container{gpuContainer("main", "", "4")}, want: 4},
		{name: "request wins over limit", apps: []corev1.Container{gpuContainer("main", "1", "3")}, want: 1},
		{name: "app containers sum", apps: []corev1.Container{gpuContainer("a", "1", ""), gpuContainer("b", "", "2")}, want: 3},
		{name: "init bigger than app",
			init: []corev1.Container{gpuContainer("warm", "4", "4")},
			apps: []corev1.Container{gpuContainer("main", "1", "1")}, want: 4},
		{name: "init smaller than app",
			init: []corev1.Container{gpuContainer("warm", "1", "1")},
			apps: []corev1.Container{gpuContainer("main", "2", "2")}, want: 2},
		{name: "sidecar adds to app",
			init: []corev1.Container{sidecar(gpuContainer("side", "1", "1"))},
			apps: []corev1.Container{gpuContainer("main", "2", "2")}, want: 3},
		{name: "sidecar before init adds to it",
			init: []corev1.Container{sidecar(gpuContainer("side", "2", "")), gpuContainer("warm", "3", "")},
			apps: []corev1.Container{gpuContainer("main", "1", "")}, want: 5},
		{name: "sidecar after init doesn't add to it",
			init: []corev1.Container{gpuContainer("warm", "3", ""), sidecar(gpuContainer("side", "2", ""))},
			apps: []corev1.Container{gpuContainer("main", "", "")}, want: 3},
		{name: "only sidecars", init: []corev1.Container{sidecar(gpuContainer("s1", "1", "")), sidecar(gpuContainer("s2", "1", ""))}, want: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &corev1.Pod{Spec: corev1.PodSpec{InitContainers: tt.init, Containers: tt.apps}}
			require.Equal(t, tt.want, podGPURequest(p))
		})
	}
}
