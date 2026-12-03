// Package servingidentity checks Kubernetes evidence for the already selected
// public transport. It does not configure or change routing.
package servingidentity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const DNSTransportManager = "fugue-dns-transport"

func FrontService(services []corev1.Service, node model.EdgeNode, namespace string) (*corev1.Service, error) {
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

func FrontPod(service corev1.Service, pods []corev1.Pod, node model.EdgeNode) (*corev1.Pod, int, error) {
	var selected *corev1.Pod
	port := 0
	for index := range pods {
		pod := &pods[index]
		if pod.Spec.NodeName != node.ID || !ServiceSelectsPod(service, *pod) {
			continue
		}
		if selected != nil || pod.DeletionTimestamp != nil || pod.UID == "" || pod.ResourceVersion == "" || pod.Namespace != service.Namespace || !PodReady(*pod) || pod.Labels["fugue.io/edge-group-id"] != node.EdgeGroupID {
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

func PodReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func ValidDNSPublicTransport(svc corev1.Service, namespace string) bool {
	generation, err := strconv.ParseInt(svc.Annotations["transport.fugue.dev/generation"], 10, 64)
	if err != nil || generation <= 0 || svc.Name == "" || svc.UID == "" || svc.ResourceVersion == "" || svc.Namespace != namespace || svc.DeletionTimestamp != nil || svc.Labels["app.kubernetes.io/managed-by"] != DNSTransportManager || svc.Spec.Type != corev1.ServiceTypeClusterIP || svc.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal || svc.Spec.InternalTrafficPolicy == nil || *svc.Spec.InternalTrafficPolicy != corev1.ServiceInternalTrafficPolicyLocal || svc.Spec.PublishNotReadyAddresses || len(svc.Spec.Selector) == 0 || len(svc.Spec.ExternalIPs) != 1 || len(svc.Spec.Ports) != 2 {
		return false
	}
	ports := make([]map[string]any, 0, 2)
	protocols := map[corev1.Protocol]bool{}
	for _, port := range svc.Spec.Ports {
		if port.Port != 53 || port.TargetPort.Type != intstr.Int || port.TargetPort.IntVal <= 0 || port.TargetPort.IntVal > 65535 || port.Name == "" || (port.Protocol != corev1.ProtocolTCP && port.Protocol != corev1.ProtocolUDP) || protocols[port.Protocol] {
			return false
		}
		protocols[port.Protocol] = true
		ports = append(ports, map[string]any{"name": port.Name, "protocol": port.Protocol, "port": port.Port, "targetPort": port.TargetPort.IntVal})
	}
	spec := map[string]any{"type": svc.Spec.Type, "externalIPs": svc.Spec.ExternalIPs, "externalTrafficPolicy": svc.Spec.ExternalTrafficPolicy, "internalTrafficPolicy": *svc.Spec.InternalTrafficPolicy, "publishNotReadyAddresses": false, "selector": svc.Spec.Selector, "ports": ports}
	raw, err := json.Marshal(spec)
	digest := sha256.Sum256(raw)
	return err == nil && svc.Annotations["transport.fugue.dev/digest"] == "sha256:"+hex.EncodeToString(digest[:])
}

func EndpointsMatch(svc corev1.Service, pod corev1.Pod, slices []discoveryv1.EndpointSlice, positive bool) bool {
	addresses := map[string]bool{}
	for _, ip := range pod.Status.PodIPs {
		addresses[ip.IP] = true
	}
	addresses[pod.Status.PodIP] = true
	seen := map[string]bool{}
	matched := false
	for _, slice := range slices {
		owner := metav1.GetControllerOf(&slice)
		if slice.UID == "" || slice.Namespace != svc.Namespace || slice.DeletionTimestamp != nil || slice.Labels[discoveryv1.LabelServiceName] != svc.Name || owner == nil || owner.APIVersion != "v1" || owner.Kind != "Service" || owner.Name != svc.Name || owner.UID != svc.UID || len(slice.Ports) != len(svc.Spec.Ports) {
			return false
		}
		for _, required := range svc.Spec.Ports {
			found := 0
			for _, port := range slice.Ports {
				if port.Name != nil && *port.Name == required.Name && port.Protocol != nil && *port.Protocol == required.Protocol && port.Port != nil && *port.Port == required.TargetPort.IntVal {
					found++
				}
			}
			if found != 1 {
				return false
			}
		}
		for _, endpoint := range slice.Endpoints {
			if endpoint.NodeName == nil {
				return false
			}
			if *endpoint.NodeName != pod.Spec.NodeName {
				continue // Local traffic never selects a backend on another node.
			}
			ref := endpoint.TargetRef
			if ref == nil || ref.Kind != "Pod" || (ref.APIVersion != "" && ref.APIVersion != "v1") || ref.Namespace != pod.Namespace || ref.Name != pod.Name || ref.UID != pod.UID || len(endpoint.Addresses) == 0 || endpoint.Conditions.Terminating != nil && *endpoint.Conditions.Terminating {
				return false
			}
			if positive && (endpoint.Conditions.Ready == nil || !*endpoint.Conditions.Ready || endpoint.Conditions.Serving != nil && !*endpoint.Conditions.Serving) {
				return false
			}
			for _, address := range endpoint.Addresses {
				ip, err := netip.ParseAddr(address)
				if err != nil || !addresses[address] || seen[address] || (slice.AddressType == discoveryv1.AddressTypeIPv4) != ip.Is4() || (slice.AddressType != discoveryv1.AddressTypeIPv4 && slice.AddressType != discoveryv1.AddressTypeIPv6) {
					return false
				}
				seen[address] = true
			}
			matched = true
		}
	}
	return matched
}

func ServiceSelectsPod(svc corev1.Service, pod corev1.Pod) bool {
	if len(svc.Spec.Selector) == 0 {
		return false
	}
	for key, value := range svc.Spec.Selector {
		if pod.Labels[key] != value {
			return false
		}
	}
	return true
}

func PublicDNSTransportForNode(services []corev1.Service, node corev1.Node, namespace string) (*corev1.Service, int) {
	var selected *corev1.Service
	for i := range services {
		svc := &services[i]
		public, local := false, false
		for _, port := range svc.Spec.Ports {
			public = public || port.Port == 53
		}
		for _, address := range node.Status.Addresses {
			local = local || slices.Contains(svc.Spec.ExternalIPs, address.Address)
		}
		if !public || !local {
			continue
		}
		if selected != nil || !ValidDNSPublicTransport(*svc, namespace) {
			return nil, http.StatusConflict
		}
		selected = svc
	}
	return selected, http.StatusOK
}
