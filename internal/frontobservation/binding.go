// Package frontobservation binds read-only evidence to the selected, unchanged Front.
package frontobservation

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ReadJSON is a read-only client restricted to the Kubernetes API.
type ReadJSON func(context.Context, string, any) error

func SelectService(services []corev1.Service, node model.EdgeNode, namespace string) (*corev1.Service, error) {
	var selected *corev1.Service
	for index := range services {
		service := &services[index]
		public := false
		for _, address := range service.Spec.ExternalIPs {
			public = public || address != "" && (address == node.PublicIPv4 || address == node.PublicIPv6)
		}
		https := false
		for _, port := range service.Spec.Ports {
			https = https || port.Port == 443 && port.Protocol == corev1.ProtocolTCP
		}
		if !public || !https {
			continue
		}
		if selected != nil || service.Namespace != namespace || service.UID == "" || service.ResourceVersion == "" || service.DeletionTimestamp != nil || service.Spec.Type != corev1.ServiceTypeClusterIP || service.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal || service.Spec.PublishNotReadyAddresses || len(service.Spec.Selector) == 0 || service.Labels["app.kubernetes.io/managed-by"] != "fugue-front-serving-transport" || service.Annotations["transport.fugue.dev/phase"] != "serving" {
			return nil, errors.New("ambiguous or invalid public Front transport")
		}
		generation, err := strconv.ParseUint(service.Annotations["transport.fugue.dev/generation"], 10, 64)
		if err != nil || generation == 0 {
			return nil, errors.New("public Front transport generation unavailable")
		}
		ports := []map[string]any{}
		for _, port := range service.Spec.Ports {
			if port.TargetPort.Type != intstr.Int || port.TargetPort.IntVal != port.Port || port.Protocol != corev1.ProtocolTCP || port.Name == "" || (port.Port != 80 && port.Port != 443) || port.NodePort != 0 || port.AppProtocol != nil {
				return nil, errors.New("public Front transport ports invalid")
			}
			ports = append(ports, map[string]any{"name": port.Name, "protocol": port.Protocol, "port": port.Port, "targetPort": port.TargetPort.IntVal})
		}
		projection := map[string]any{"type": service.Spec.Type, "selector": service.Spec.Selector, "ports": ports, "externalIPs": service.Spec.ExternalIPs, "externalTrafficPolicy": service.Spec.ExternalTrafficPolicy, "publishNotReadyAddresses": false}
		digest, err := platformconfig.Digest(projection)
		if err != nil || digest != service.Annotations["transport.fugue.dev/digest"] {
			return nil, errors.New("public Front transport declaration mismatch")
		}
		selected = service
	}
	if selected == nil {
		return nil, errors.New("public Front transport unavailable")
	}
	return selected, nil
}

func SelectPod(service corev1.Service, pods []corev1.Pod, node model.EdgeNode) (*corev1.Pod, int, error) {
	var selected *corev1.Pod
	port := 0
	for index := range pods {
		pod := &pods[index]
		if pod.Spec.NodeName != node.ID || !servingidentity.ServiceSelectsPod(service, *pod) {
			continue
		}
		if selected != nil || pod.DeletionTimestamp != nil || pod.UID == "" || pod.ResourceVersion == "" || pod.Namespace != service.Namespace || !servingidentity.PodReady(*pod) || pod.Labels["fugue.io/edge-group-id"] != node.EdgeGroupID {
			return nil, 0, errors.New("ambiguous or unready public Front pod")
		}
		for _, container := range pod.Spec.Containers {
			if container.Name != "edge-front" || len(container.Command) != 1 || container.Command[0] != "/usr/local/bin/fugue-edge-front" || !strings.Contains(container.Image, "@sha256:") {
				continue
			}
			for _, status := range pod.Status.ContainerStatuses {
				if status.Name == container.Name && status.Ready && status.State.Running != nil && strings.TrimPrefix(status.ImageID, "docker-pullable://") == container.Image {
					for _, listener := range container.Ports {
						if listener.Name == "health" && listener.Protocol == corev1.ProtocolTCP && listener.ContainerPort > 0 && listener.ContainerPort <= 65535 {
							port = int(listener.ContainerPort)
						}
					}
				}
			}
		}
		selected = pod
	}
	if selected == nil || port == 0 {
		return nil, 0, errors.New("public Front process identity unavailable")
	}
	return selected, port, nil
}

type Binding struct {
	Service                    *corev1.Service
	Pod                        *corev1.Pod
	endpoints                  []discoveryv1.EndpointSlice
	Base, slicePath, ProxyPath string
}

func BindingError(reason string) error {
	return errors.New("public Front runtime binding failed: " + reason)
}

func Resolve(ctx context.Context, read ReadJSON, namespace string, node model.EdgeNode) (Binding, error) {
	base := "/api/v1/namespaces/" + url.PathEscape(namespace)
	var services corev1.ServiceList
	if read(ctx, base+"/services?limit=256", &services) != nil || services.Continue != "" {
		return Binding{}, BindingError("runtime_inventory_unavailable")
	}
	service, err := SelectService(services.Items, node, namespace)
	if err != nil {
		return Binding{}, BindingError("serving_service_identity")
	}
	// Only narrow discovery to possible matches; keep the complete Service
	// inventory above to detect conflicting owners of an external IP/port.
	// Preserve the local matcher's treatment of absent, empty-valued labels.
	nonempty := make(labels.Set, len(service.Spec.Selector))
	for key, value := range service.Spec.Selector {
		if value != "" {
			nonempty[key] = value
		}
	}
	podQuery := url.Values{"fieldSelector": {"spec.nodeName=" + node.ID}, "limit": {"256"}}
	if len(nonempty) != 0 {
		podQuery.Set("labelSelector", labels.SelectorFromSet(nonempty).String())
	}
	var pods corev1.PodList
	if read(ctx, base+"/pods?"+podQuery.Encode(), &pods) != nil || pods.Continue != "" {
		return Binding{}, BindingError("runtime_inventory_unavailable")
	}
	pod, port, err := SelectPod(*service, pods.Items, node)
	if err != nil {
		return Binding{}, BindingError("serving_pod_identity")
	}
	slicePath := "/apis/discovery.k8s.io/v1/namespaces/" + url.PathEscape(namespace) + "/endpointslices?" + url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + service.Name}, "limit": {"256"}}.Encode()
	var endpoints discoveryv1.EndpointSliceList
	if read(ctx, slicePath, &endpoints) != nil || endpoints.Continue != "" || !servingidentity.EndpointsMatch(*service, *pod, endpoints.Items, true) {
		return Binding{}, BindingError("serving_endpoints_identity")
	}
	path := base + "/pods/" + url.PathEscape(pod.Name+":"+strconv.Itoa(port)) + "/proxy"
	return Binding{service, pod, endpoints.Items, base, slicePath, path}, nil
}

func (b Binding) VerifiedBackend(ctx context.Context, read ReadJSON, node model.EdgeNode) (*model.EdgeClientNetworkBackend, error) {
	var currentServices corev1.ServiceList
	var currentPod corev1.Pod
	var currentEndpoints discoveryv1.EndpointSliceList
	if read(ctx, b.Base+"/services?limit=256", &currentServices) != nil || currentServices.Continue != "" || read(ctx, b.Base+"/pods/"+url.PathEscape(b.Pod.Name), &currentPod) != nil || read(ctx, b.slicePath, &currentEndpoints) != nil || currentEndpoints.Continue != "" {
		return nil, BindingError("runtime_recheck_unavailable")
	}
	current, err := SelectService(currentServices.Items, node, b.Service.Namespace)
	if err != nil || current.UID != b.Service.UID || current.ResourceVersion != b.Service.ResourceVersion || currentPod.UID != b.Pod.UID || currentPod.ResourceVersion != b.Pod.ResourceVersion || !reflect.DeepEqual(currentEndpoints.Items, b.endpoints) {
		return nil, BindingError("runtime_changed_during_observation")
	}
	digest, err := platformconfig.Digest(b.endpoints)
	if err != nil {
		return nil, BindingError("endpoints_digest_invalid")
	}
	return &model.EdgeClientNetworkBackend{Namespace: b.Pod.Namespace, PodName: b.Pod.Name, PodUID: string(b.Pod.UID), PodVersion: b.Pod.ResourceVersion,
		ServiceName: b.Service.Name, ServiceUID: string(b.Service.UID), ServiceVersion: b.Service.ResourceVersion, EndpointsDigest: digest}, nil
}
