package api

import (
	"net/netip"
	"testing"

	"fugue/internal/releaseproof"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

func TestRevisionOriginRequiresExactSliceOwnerEndpointAndPort(t *testing.T) {
	svc := corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "revision", Namespace: "fixture", UID: "vip-service"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Protocol: corev1.ProtocolTCP, Port: 8080, TargetPort: intstr.FromInt(9000)}}},
	}
	proof := releaseproof.Readiness{EndpointPods: []releaseproof.EndpointPodIdentity{{PodName: "example-pod", PodUID: "verified-pod", Addresses: []string{"192.0.2.8"}}}}
	exact := discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Namespace: "fixture",
			Labels:          map[string]string{discoveryv1.LabelServiceName: "revision", discoveryv1.LabelManagedBy: "endpointslice-controller.k8s.io"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: "revision", UID: "vip-service", Controller: ptr.To(true)}},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Name: ptr.To("http"), Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To[int32](9000)}},
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"192.0.2.8"}, Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
			TargetRef: &corev1.ObjectReference{APIVersion: "v1", Namespace: "fixture", Kind: "Pod", Name: "example-pod", UID: "verified-pod"}}},
	}
	vip := netip.MustParseAddr("192.0.2.99")
	testkit.Require(t, revisionOriginEndpointsReady(svc, proof, []discoveryv1.EndpointSlice{exact}, vip), "expected verified cohort to be usable")
	for _, tc := range []struct {
		name   string
		mutate func(*discoveryv1.EndpointSlice)
	}{
		{"other revision Service", func(s *discoveryv1.EndpointSlice) { s.OwnerReferences[0].UID = "previous-service" }},
		{"other slice controller", func(s *discoveryv1.EndpointSlice) { s.Labels[discoveryv1.LabelManagedBy] = "another-controller" }},
		{"other port", func(s *discoveryv1.EndpointSlice) { *s.Ports[0].Port = 8111 }},
		{"other protocol", func(s *discoveryv1.EndpointSlice) { *s.Ports[0].Protocol = corev1.ProtocolUDP }},
		{"recreated Pod at same IP", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].TargetRef.UID = "new-pod" }},
		{"unexpected address", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].Addresses[0] = "192.0.2.7" }},
		{"terminating endpoint", func(s *discoveryv1.EndpointSlice) { s.Endpoints[0].Conditions.Terminating = ptr.To(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := exact.DeepCopy()
			tc.mutate(s)
			testkit.Require(t, !revisionOriginEndpointsReady(svc, proof, []discoveryv1.EndpointSlice{*s}, vip), "issued lease for an unverified backend")
		})
	}
}
