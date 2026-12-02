// Package servingidentity validates read-only Kubernetes serving ownership.
package servingidentity

import (
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"net/netip"
)

func PodReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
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
