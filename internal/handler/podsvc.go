package handler

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	listersv1 "k8s.io/client-go/listers/core/v1"
)

// labelManaged marks the objects the hub manages (sync.LabelManaged).
const labelManaged = "hub.local/managed"

// PodServices looks up hub-managed Services for /svc/ to GPU pods (spec 13
// §10.2) from an informer cache, never with a request to the apiserver:
// a Jupyter page loads dozens of assets.
type PodServices interface {
	// HasSynced reports whether the cache has its first full list.
	HasSynced() bool
	// Get returns the Service, or nil if the cache doesn't have it.
	Get(namespace, name string) (*corev1.Service, error)
}

type podServices struct {
	lister listersv1.ServiceLister
	synced func() bool
}

// NewPodServices starts a Service informer filtered to hub.local/managed=true
// and returns its lookup; it stops when ctx ends. It doesn't wait for the
// first sync: /svc/ answers 503 for pod namespaces until then.
func NewPodServices(ctx context.Context, kube kubernetes.Interface) PodServices {
	f := informers.NewSharedInformerFactoryWithOptions(kube, 0, informers.WithTweakListOptions(func(o *metav1.ListOptions) {
		o.LabelSelector = labelManaged + "=true"
	}))
	inf := f.Core().V1().Services()
	ps := &podServices{lister: inf.Lister(), synced: inf.Informer().HasSynced}
	f.Start(ctx.Done())
	return ps
}

func (p *podServices) HasSynced() bool { return p.synced() }

func (p *podServices) Get(namespace, name string) (*corev1.Service, error) {
	s, err := p.lister.Services(namespace).Get(name)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return s, err
}

// podServiceHasPort reports whether s is hub-managed and declares port.
func podServiceHasPort(s *corev1.Service, port int) bool {
	if s == nil || s.Labels[labelManaged] != "true" {
		return false
	}
	for _, p := range s.Spec.Ports {
		if int(p.Port) == port {
			return true
		}
	}
	return false
}
