package releaseguardian

import (
	"net/netip"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NodeWorkerEndpointsMatch requires the Service to select exactly the supplied
// Front Pod and resolve every declared TCP port to the same target port.
func NodeWorkerEndpointsMatch(s corev1.Service, front corev1.Pod, slices []discoveryv1.EndpointSlice, requireReady bool) bool {
	podIP, err := netip.ParseAddr(front.Status.PodIP)
	if err != nil || podIP.Zone() != "" || !podIP.IsGlobalUnicast() || front.UID == "" || s.UID == "" {
		return false
	}
	total := 0
	for _, slice := range slices {
		if slice.Namespace != s.Namespace || slice.DeletionTimestamp != nil || slice.ResourceVersion == "" ||
			slice.Labels[discoveryv1.LabelServiceName] != s.Name || len(slice.Ports) != len(s.Spec.Ports) || len(slice.Ports) == 0 {
			return false
		}
		owner := metav1.GetControllerOfNoCopy(&slice)
		if owner == nil || owner.APIVersion != "v1" || owner.Kind != "Service" || owner.Name != s.Name || owner.UID != s.UID {
			return false
		}
		ports := map[string]int32{}
		for _, p := range slice.Ports {
			if p.Name == nil || p.Protocol == nil || *p.Protocol != corev1.ProtocolTCP || p.Port == nil || *p.Port <= 0 {
				return false
			}
			if _, duplicate := ports[*p.Name]; duplicate {
				return false
			}
			ports[*p.Name] = *p.Port
		}
		for _, p := range s.Spec.Ports {
			if p.Protocol != corev1.ProtocolTCP || p.TargetPort.IntVal <= 0 || ports[p.Name] != p.TargetPort.IntVal {
				return false
			}
			delete(ports, p.Name)
		}
		for _, e := range slice.Endpoints {
			total++
			ref := e.TargetRef
			if total > 1 || e.NodeName == nil || *e.NodeName != front.Spec.NodeName || ref == nil || ref.Kind != "Pod" ||
				ref.Name != front.Name || ref.Namespace != front.Namespace || ref.UID != front.UID || len(e.Addresses) != 1 ||
				e.Addresses[0] != front.Status.PodIP || requireReady && (e.Conditions.Ready == nil || !*e.Conditions.Ready ||
				e.Conditions.Serving != nil && !*e.Conditions.Serving) || e.Conditions.Terminating != nil && *e.Conditions.Terminating ||
				podIP.Is4() && slice.AddressType != discoveryv1.AddressTypeIPv4 || podIP.Is6() && slice.AddressType != discoveryv1.AddressTypeIPv6 {
				return false
			}
		}
	}
	return total == 1
}
