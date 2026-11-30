package releaseguardian

import (
	"errors"
	"net/netip"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// SelectNodeWorkerService checks the exact public Service and competing
// claims on its address in the supplied namespace inventory.
func SelectNodeWorkerService(services []corev1.Service, uid, ns string) (corev1.Service, netip.Addr, error) {
	var service corev1.Service
	var ip netip.Addr
	for _, s := range services {
		if string(s.UID) != uid || uid == "" {
			continue
		}
		if service.UID != "" || !liveRecoveryObject(&s, ns, s.Name) ||
			s.Labels["app.kubernetes.io/managed-by"] != "fugue-front-serving-transport" ||
			s.Spec.Type != corev1.ServiceTypeClusterIP || s.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal ||
			len(s.Spec.ExternalIPs) != 1 || len(s.Spec.Selector) == 0 || s.Spec.PublishNotReadyAddresses ||
			len(s.Spec.Ports) != 2 {
			return service, ip, errors.New("node Worker public Service has unexpected identity, listener or policy")
		}
		if _, err := labels.ValidatedSelectorFromSet(labels.Set(s.Spec.Selector)); err != nil {
			return service, ip, err
		}
		var err error
		ip, err = netip.ParseAddr(s.Spec.ExternalIPs[0])
		if err != nil || ip.Zone() != "" || !ip.IsGlobalUnicast() {
			return service, ip, errors.New("invalid node Worker public address")
		}
		ports := map[string]int32{}
		for _, p := range s.Spec.Ports {
			if p.Protocol != corev1.ProtocolTCP || p.NodePort != 0 ||
				(p.Name != "http" || p.Port != 80 || p.TargetPort.IntVal != 80 || p.TargetPort.StrVal != "") &&
					(p.Name != "https" || p.Port != 443 || p.TargetPort.IntVal != 443 || p.TargetPort.StrVal != "") {
				return service, ip, errors.New("unexpected node Worker public Service port")
			}
			ports[p.Name] = p.Port
		}
		if len(ports) != 2 {
			return service, ip, errors.New("duplicate node Worker public Service port")
		}
		service = s
	}
	if service.UID == "" {
		return service, ip, errors.New("exact node Worker public Service is absent")
	}
	for _, other := range services {
		if other.UID == service.UID {
			continue
		}
		addresses := append([]string{}, other.Spec.ExternalIPs...)
		addresses = append(addresses, other.Spec.LoadBalancerIP)
		for _, ingress := range other.Status.LoadBalancer.Ingress {
			addresses = append(addresses, ingress.IP)
		}
		for _, address := range addresses {
			parsed, err := netip.ParseAddr(address)
			if err != nil || parsed.Unmap() != ip.Unmap() {
				continue
			}
			for _, p := range other.Spec.Ports {
				if (p.Port == 80 || p.Port == 443) && (p.Protocol == "" || p.Protocol == corev1.ProtocolTCP) {
					return service, ip, errors.New("another Service claims the node Worker public address")
				}
			}
		}
	}
	return service, ip, nil
}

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
