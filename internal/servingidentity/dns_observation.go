package servingidentity

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// DNSObservationPort resolves the local readiness endpoint from the single
// container that owns all DNS target sockets of the selected Service.
func DNSObservationPort(pod corev1.Pod, svc corev1.Service) (int32, bool) {
	var result int32
	matches := 0
	for _, container := range pod.Spec.Containers {
		owns := len(svc.Spec.Ports) > 0
		for _, required := range svc.Spec.Ports {
			count := 0
			for _, port := range container.Ports {
				if required.TargetPort.Type == intstr.Int && port.ContainerPort == required.TargetPort.IntVal && port.Protocol == required.Protocol {
					count++
				}
			}
			owns = owns && count == 1
		}
		if !owns {
			continue
		}
		matches++
		if container.ReadinessProbe == nil || container.ReadinessProbe.HTTPGet == nil {
			return 0, false
		}
		probe := container.ReadinessProbe.HTTPGet
		if probe.Host != "" || probe.Scheme != "" && probe.Scheme != corev1.URISchemeHTTP {
			return 0, false
		}
		if probe.Port.Type == intstr.Int {
			result = probe.Port.IntVal
		} else {
			count := 0
			for _, port := range container.Ports {
				if port.Name == probe.Port.StrVal && port.Protocol == corev1.ProtocolTCP {
					result = port.ContainerPort
					count++
				}
			}
			if count != 1 {
				return 0, false
			}
		}
	}
	return result, matches == 1 && result > 0 && result <= 65535
}
