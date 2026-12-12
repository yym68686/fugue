// Package backendreader reads observation-only endpoints of selected serving
// Pods. It does not accept caller-provided URLs or use the Kubernetes proxy.
package backendreader

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer/offlinerecovery/edgecode"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	discoveryclient "k8s.io/client-go/kubernetes/typed/discovery/v1"
	"k8s.io/client-go/rest"
)

const listLimit = 256

var (
	ErrInventory   = errors.New("backend metadata unavailable")
	ErrSelection   = errors.New("public serving backend not uniquely selected")
	ErrChanged     = errors.New("public serving backend changed during observation")
	ErrDiagnostics = errors.New("selected backend diagnostics unavailable")
)

// Inventory is a read-only view of one namespace, with a named node lookup
// for the DNS Service's public transport address check.
type Inventory interface {
	Services(context.Context, metav1.ListOptions) (*corev1.ServiceList, error)
	Pods(context.Context, metav1.ListOptions) (*corev1.PodList, error)
	Endpoints(context.Context, metav1.ListOptions) (*discoveryv1.EndpointSliceList, error)
	Node(context.Context, string) (*corev1.Node, error)
}

type Diagnostics interface {
	ReadFront(context.Context, observationdiagnostics.Endpoint, any) error
	ReadDNS(context.Context, observationdiagnostics.Endpoint, any) error
}

type Reader struct {
	business  *edgecode.Reader
	namespace string
	inventory Inventory
	read      Diagnostics
}

func New(namespace string, inventory Inventory, read Diagnostics) (*Reader, error) {
	if namespace == "" || len(validation.IsDNS1123Label(namespace)) != 0 || inventory == nil || read == nil {
		return nil, errors.New("invalid backend reader configuration")
	}
	return &Reader{namespace: namespace, inventory: inventory, read: read}, nil
}

func OpenInCluster(namespace string, read Diagnostics) (*Reader, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil || cfg.TLSClientConfig.CAFile == "" {
		return nil, ErrInventory
	}
	cfg.Timeout, cfg.QPS, cfg.Burst = 3*time.Second, 20, 8
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	hc, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, ErrInventory
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	core, err := coreclient.NewForConfigAndClient(cfg, hc)
	if err != nil {
		return nil, ErrInventory
	}
	discovery, err := discoveryclient.NewForConfigAndClient(cfg, hc)
	if err != nil {
		return nil, ErrInventory
	}
	reader, err := New(namespace, kubeInventory{core.Services(namespace), core.Pods(namespace), discovery.EndpointSlices(namespace), core.Nodes()}, read)
	if err != nil {
		return nil, err
	}
	reader.business = &edgecode.Reader{Client: hc, BaseURL: cfg.Host, Namespace: namespace}
	return reader, nil
}

type kubeInventory struct {
	services  coreclient.ServiceInterface
	pods      coreclient.PodInterface
	endpoints discoveryclient.EndpointSliceInterface
	nodes     coreclient.NodeInterface
}

func (k kubeInventory) Services(ctx context.Context, opts metav1.ListOptions) (*corev1.ServiceList, error) {
	return k.services.List(ctx, opts)
}
func (k kubeInventory) Pods(ctx context.Context, opts metav1.ListOptions) (*corev1.PodList, error) {
	return k.pods.List(ctx, opts)
}
func (k kubeInventory) Endpoints(ctx context.Context, opts metav1.ListOptions) (*discoveryv1.EndpointSliceList, error) {
	return k.endpoints.List(ctx, opts)
}
func (k kubeInventory) Node(ctx context.Context, name string) (*corev1.Node, error) {
	return k.nodes.Get(ctx, name, metav1.GetOptions{})
}

type selected struct {
	service *corev1.Service
	pod     *corev1.Pod
	slices  []discoveryv1.EndpointSlice
	target  observationdiagnostics.Endpoint
}

func (s selected) matches(other selected) bool {
	return s.service.UID == other.service.UID && s.service.ResourceVersion == other.service.ResourceVersion &&
		s.pod.UID == other.pod.UID && s.pod.ResourceVersion == other.pod.ResourceVersion && s.target == other.target &&
		reflect.DeepEqual(s.slices, other.slices)
}

func (s selected) identity() (model.EdgeClientNetworkBackend, error) {
	digest, err := platformconfig.Digest(s.slices)
	if err != nil {
		return model.EdgeClientNetworkBackend{}, ErrSelection
	}
	return model.EdgeClientNetworkBackend{
		Namespace: s.pod.Namespace, PodName: s.pod.Name, PodUID: string(s.pod.UID), PodVersion: s.pod.ResourceVersion,
		ServiceName: s.service.Name, ServiceUID: string(s.service.UID), ServiceVersion: s.service.ResourceVersion,
		EndpointsDigest: digest,
	}, nil
}

func (r *Reader) bind(ctx context.Context, svc *corev1.Service, pod *corev1.Pod, container, role string) (selected, error) {
	if pod.Spec.HostNetwork {
		return selected{}, ErrSelection
	}
	target, err := observationdiagnostics.SelectEndpoint(*pod, container, role)
	if err != nil {
		return selected{}, ErrDiagnostics
	}
	opts := metav1.ListOptions{LabelSelector: labels.Set{discoveryv1.LabelServiceName: svc.Name}.String(), Limit: listLimit}
	list, err := r.inventory.Endpoints(ctx, opts)
	if err != nil || list == nil || list.Continue != "" || len(list.Items) > listLimit {
		return selected{}, ErrInventory
	}
	if !servingidentity.EndpointsMatch(*svc, *pod, list.Items, true) {
		return selected{}, ErrSelection
	}
	// EndpointsMatch already proves that local references belong to this
	// exact Pod. The address used by mTLS must itself be in those endpoints.
	for _, slice := range list.Items {
		for _, endpoint := range slice.Endpoints {
			if endpoint.NodeName == nil || *endpoint.NodeName != pod.Spec.NodeName ||
				endpoint.TargetRef == nil || endpoint.TargetRef.UID != pod.UID {
				continue
			}
			for _, address := range endpoint.Addresses {
				if address == target.Address {
					ordered := slices.Clone(list.Items)
					slices.SortFunc(ordered, func(a, b discoveryv1.EndpointSlice) int { return strings.Compare(a.Name, b.Name) })
					return selected{svc, pod, ordered, target}, nil
				}
			}
		}
	}
	return selected{}, ErrSelection
}

func (r *Reader) services(ctx context.Context, selector string) ([]corev1.Service, error) {
	list, err := r.inventory.Services(ctx, metav1.ListOptions{LabelSelector: selector, Limit: listLimit})
	if err != nil || list == nil || list.Continue != "" || len(list.Items) > listLimit {
		return nil, ErrInventory
	}
	return list.Items, nil
}

func (r *Reader) pods(ctx context.Context, opts metav1.ListOptions) ([]corev1.Pod, error) {
	opts.Limit = listLimit
	list, err := r.inventory.Pods(ctx, opts)
	if err != nil || list == nil || list.Continue != "" || len(list.Items) > listLimit {
		return nil, ErrInventory
	}
	return list.Items, nil
}
