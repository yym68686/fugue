package backendreader

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/servingidentity"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

const (
	namespace = "platform-system-test"
	nodeName  = "edge-fixture"
	address   = "10.0.0.2"
	publicIP  = "192.0.2.10"
)

type fixture struct {
	svc   corev1.ServiceList
	pods  corev1.PodList
	slice discoveryv1.EndpointSliceList
	node  corev1.Node
	t     *testing.T
}

func (f *fixture) Services(_ context.Context, opts metav1.ListOptions) (*corev1.ServiceList, error) {
	want := ""
	if f.svc.Items[0].Spec.Ports[0].Port == 53 {
		want = "app.kubernetes.io/managed-by=fugue-dns-transport"
	}
	if opts.Limit != listLimit || opts.LabelSelector != want {
		f.t.Errorf("unexpected Service query: %+v", opts)
	}
	return f.svc.DeepCopy(), nil
}

func (f *fixture) Pods(_ context.Context, opts metav1.ListOptions) (*corev1.PodList, error) {
	want := ""
	if f.svc.Items[0].Spec.Ports[0].Port == 443 {
		want = "app=backend"
	}
	if opts.Limit != listLimit || opts.LabelSelector != want || opts.FieldSelector != "spec.nodeName="+nodeName {
		f.t.Errorf("unexpected Pod query: %+v", opts)
	}
	return f.pods.DeepCopy(), nil
}

func (f *fixture) Endpoints(_ context.Context, opts metav1.ListOptions) (*discoveryv1.EndpointSliceList, error) {
	if opts.Limit != listLimit || opts.LabelSelector != discoveryv1.LabelServiceName+"=public" {
		f.t.Errorf("unexpected EndpointSlice query: %+v", opts)
	}
	return f.slice.DeepCopy(), nil
}

func (f *fixture) Node(_ context.Context, name string) (*corev1.Node, error) {
	if name != nodeName {
		f.t.Errorf("unexpected Node query: %s", name)
	}
	return f.node.DeepCopy(), nil
}

type diagnosticStub struct {
	front func(observationdiagnostics.Endpoint, *frontnetwork.PassiveBatch) error
	dns   func(observationdiagnostics.Endpoint, *dnsserver.DNSDecisionSnapshot) error
}

func (s diagnosticStub) ReadFront(_ context.Context, ep observationdiagnostics.Endpoint, out any) error {
	return s.front(ep, out.(*frontnetwork.PassiveBatch))
}

func (s diagnosticStub) ReadDNS(_ context.Context, ep observationdiagnostics.Endpoint, out any) error {
	return s.dns(ep, out.(*dnsserver.DNSDecisionSnapshot))
}

func newFixture(t *testing.T, dns bool) *fixture {
	t.Helper()
	container := frontContainer
	labels := map[string]string{"app": "backend"}
	manager := "fugue-front-serving-transport"
	ports := []corev1.ServicePort{{Name: "https", Port: 443, TargetPort: intstr.FromInt32(443), Protocol: corev1.ProtocolTCP}}
	if dns {
		container, manager = "dns-server", servingidentity.DNSTransportManager
		ports = []corev1.ServicePort{{Name: "dns-udp", Port: 53, TargetPort: intstr.FromInt32(53), Protocol: corev1.ProtocolUDP},
			{Name: "dns-tcp", Port: 53, TargetPort: intstr.FromInt32(53), Protocol: corev1.ProtocolTCP}}
	}
	svc := corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "public", Namespace: namespace, UID: "service-uid", ResourceVersion: "11",
		Labels: map[string]string{"app.kubernetes.io/managed-by": manager}, Annotations: map[string]string{"transport.fugue.dev/generation": "1"}},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
			ExternalIPs: []string{publicIP}, Selector: labels, Ports: ports}}
	image := "ghcr.io/example/backend@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "backend", Namespace: namespace, UID: "pod-uid", ResourceVersion: "12",
		Labels: map[string]string{"app": "backend", "fugue.io/edge-group-id": "group-a"}},
		Spec: corev1.PodSpec{NodeName: nodeName, ServiceAccountName: "backend-account", Containers: []corev1.Container{{Name: container,
			Command: []string{"/usr/local/bin/fugue-edge-front"}, Image: image,
			Ports: []corev1.ContainerPort{{Name: observationdiagnostics.PortName, ContainerPort: 19443, Protocol: corev1.ProtocolTCP},
				{Name: "health", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: address, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: container, Ready: true, ImageID: image,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now().Add(-time.Minute))}}}}}}
	slice := discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "public-ipv4", Namespace: namespace, UID: "slice-uid", ResourceVersion: "13",
		Labels:          map[string]string{discoveryv1.LabelServiceName: svc.Name},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: svc.Name, UID: svc.UID, Controller: ptr.To(true)}}},
		AddressType: discoveryv1.AddressTypeIPv4, Endpoints: []discoveryv1.Endpoint{{Addresses: []string{address}, NodeName: ptr.To(nodeName),
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: namespace, Name: pod.Name, UID: pod.UID},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}}}}
	var projected []map[string]any
	for _, port := range ports {
		projected = append(projected, map[string]any{"name": port.Name, "protocol": port.Protocol, "port": port.Port, "targetPort": port.TargetPort.IntVal})
		slice.Ports = append(slice.Ports, discoveryv1.EndpointPort{Name: ptr.To(port.Name), Protocol: ptr.To(port.Protocol), Port: ptr.To(port.TargetPort.IntVal)})
		pod.Spec.Containers[0].Ports = append(pod.Spec.Containers[0].Ports, corev1.ContainerPort{Name: port.Name, Protocol: port.Protocol, ContainerPort: port.TargetPort.IntVal})
	}
	projection := map[string]any{"type": svc.Spec.Type, "externalIPs": svc.Spec.ExternalIPs, "selector": labels, "ports": projected,
		"externalTrafficPolicy": svc.Spec.ExternalTrafficPolicy, "publishNotReadyAddresses": false}
	if dns {
		svc.Spec.InternalTrafficPolicy = ptr.To(corev1.ServiceInternalTrafficPolicyLocal)
		projection["internalTrafficPolicy"] = *svc.Spec.InternalTrafficPolicy
		pod.Annotations = map[string]string{servingidentity.ConsumerPolicyAnnotation: `{"version":"v1","component":"dns-server","scope_key":"global","artifact_kinds":["dns_answer_bundle"]}`}
	} else {
		svc.Annotations["transport.fugue.dev/phase"] = "serving"
	}
	digest, err := platformconfig.Digest(projection)
	testkit.NoErr(t, err)
	svc.Annotations["transport.fugue.dev/digest"] = digest
	node := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, UID: "node-uid", ResourceVersion: "14"},
		Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeExternalIP, Address: publicIP}}}}
	return &fixture{svc: corev1.ServiceList{Items: []corev1.Service{svc}}, pods: corev1.PodList{Items: []corev1.Pod{pod}},
		slice: discoveryv1.EndpointSliceList{Items: []discoveryv1.EndpointSlice{slice}}, node: node, t: t}
}

func (f *fixture) reader(d diagnosticStub) *Reader {
	f.t.Helper()
	reader, err := New(namespace, f, d)
	if err != nil {
		f.t.Fatal(err)
	}
	return reader
}

func expectedTarget(role string) observationdiagnostics.Endpoint {
	return observationdiagnostics.Endpoint{Namespace: namespace, PodUID: "pod-uid", Role: role, Address: address, Port: 19443}
}

func TestReadFrontBindsToTheSelectedServingPod(t *testing.T) {
	for _, tt := range []struct {
		name         string
		before, next func(*fixture)
		want         error
	}{
		{name: "current"},
		{name: "replaced pod", next: func(f *fixture) {
			f.pods.Items[0].UID = "new-pod"
			f.slice.Items[0].Endpoints[0].TargetRef.UID = "new-pod"
		}, want: ErrChanged},
		{name: "changed endpoints", next: func(f *fixture) { f.slice.Items[0].ResourceVersion = "33" }, want: ErrChanged},
		{name: "pagination", before: func(f *fixture) { f.svc.Continue = "missing-conflict" }, want: ErrInventory},
		{name: "host network", before: func(f *fixture) { f.pods.Items[0].Spec.HostNetwork = true }, want: ErrSelection},
		{name: "sidecar port", before: func(f *fixture) {
			c := &f.pods.Items[0].Spec.Containers[0]
			port := c.Ports[0]
			c.Ports = c.Ports[1:]
			f.pods.Items[0].Spec.Containers = append(f.pods.Items[0].Spec.Containers, corev1.Container{Name: "sidecar", Ports: []corev1.ContainerPort{port}})
		}, want: ErrDiagnostics},
		{name: "same UID referenced remotely does not prove the primary IP", before: func(f *fixture) {
			pod := &f.pods.Items[0]
			pod.Status.PodIPs = []corev1.PodIP{{IP: address}, {IP: "10.0.0.3"}}
			s := &f.slice.Items[0]
			remote := *s.Endpoints[0].DeepCopy()
			remote.NodeName = ptr.To("another-node")
			s.Endpoints[0].Addresses = []string{"10.0.0.3"}
			s.Endpoints = append(s.Endpoints, remote)
		}, want: ErrSelection},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, false)
			if tt.before != nil {
				tt.before(f)
			}
			calls := 0
			r := f.reader(diagnosticStub{front: func(ep observationdiagnostics.Endpoint, batch *frontnetwork.PassiveBatch) error {
				calls++
				testkit.Checkf(t, ep == expectedTarget(observationdiagnostics.Front), "read not bound to serving Pod: %+v", ep)
				*batch = frontnetwork.PassiveBatch{Schema: frontnetwork.PassiveSchema, EdgeID: nodeName, GroupID: "group-a", Samples: []model.EdgeClientNetworkSample{}}
				if tt.next != nil {
					tt.next(f)
				}
				return nil
			}})
			got, err := r.ReadFront(t.Context(), model.EdgeNode{ID: nodeName, EdgeGroupID: "group-a", PublicIPv4: publicIP})
			if !errors.Is(err, tt.want) || tt.before != nil && calls != 0 || tt.before == nil && calls != 1 {
				t.Fatalf("read error = %v, calls = %d; want error %v", err, calls, tt.want)
			}
			testkit.Requiref(t, !(tt.want == nil && (got.Status != "ready" || got.Identity.Backend.PodUID != "pod-uid" || got.Identity.Backend.EndpointsDigest == "")), "missing bound result: %+v", got)
		})
	}
}

func dnsCandidate(now time.Time) evidence.DNSCandidate {
	kind := model.PlatformArtifactKindDNSAnswerBundle
	claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "kubernetes:" + namespace + ":backend-account:pod-uid",
		Component: model.PlatformConsumerComponentDNSServer, NodeID: nodeName, ScopeKey: "global", ArtifactKinds: []string{kind}}
	id := claims.ConsumerID()
	return evidence.DNSCandidate{Consumer: model.PlatformConsumerInstance{ConsumerID: id, CredentialID: claims.CredentialID, Component: claims.Component,
		NodeID: nodeName, ScopeKey: claims.ScopeKey, SupportedKinds: claims.ArtifactKinds, IdentityVerified: true, LastHeartbeatAt: now, ExpectedConsumerSetID: "expected"},
		Expected: &model.PlatformExpectedConsumerSet{ID: "expected", ArtifactKind: kind, Consumers: []model.PlatformExpectedConsumer{{
			ConsumerID: id, Component: claims.Component, NodeID: nodeName, ScopeKey: claims.ScopeKey, HeartbeatFreshnessSeconds: 60}}}}
}

func TestReadDNSRequiresFreshConsumerAndStableServingMetadata(t *testing.T) {
	for _, tt := range []struct {
		name   string
		before func(*fixture, *[]evidence.DNSCandidate)
		during func(*fixture, *dnsserver.DNSDecisionSnapshot)
		want   error
	}{
		{name: "current"},
		{name: "stale heartbeat", before: func(_ *fixture, c *[]evidence.DNSCandidate) {
			(*c)[0].Consumer.LastHeartbeatAt = time.Now().Add(-time.Minute)
		}, want: ErrSelection},
		{name: "old pod credential", before: func(_ *fixture, c *[]evidence.DNSCandidate) {
			(*c)[0].Consumer.CredentialID = "kubernetes:" + namespace + ":backend-account:old-uid"
		}, want: ErrSelection},
		{name: "duplicate admission", before: func(_ *fixture, c *[]evidence.DNSCandidate) { *c = append(*c, (*c)[0]) }, want: ErrSelection},
		{name: "wrong DNS container image", before: func(f *fixture, _ *[]evidence.DNSCandidate) {
			f.pods.Items[0].Status.ContainerStatuses[0].ImageID = "other-image"
		}, want: ErrSelection},
		{name: "changed node", during: func(f *fixture, _ *dnsserver.DNSDecisionSnapshot) { f.node.ResourceVersion = "34" }, want: ErrChanged},
		{name: "foreign receipt", during: func(_ *fixture, s *dnsserver.DNSDecisionSnapshot) {
			s.Receipts = []dnsserver.DNSDecisionReceipt{{NodeID: "another-node", Schema: dnsserver.DNSDecisionSchema}}
		}, want: ErrDiagnostics},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, true)
			now := time.Now().UTC()
			candidates := []evidence.DNSCandidate{dnsCandidate(now)}
			if tt.before != nil {
				tt.before(f, &candidates)
			}
			calls := 0
			r := f.reader(diagnosticStub{dns: func(ep observationdiagnostics.Endpoint, s *dnsserver.DNSDecisionSnapshot) error {
				calls++
				testkit.Checkf(t, ep == expectedTarget(observationdiagnostics.DNS), "read not bound to serving Pod: %+v", ep)
				*s = dnsserver.DNSDecisionSnapshot{NodeID: nodeName, ProcessID: "process-1"}
				if tt.during != nil {
					tt.during(f, s)
				}
				return nil
			}})
			got, err := r.ReadDNS(t.Context(), nodeName, candidates, now)
			if !errors.Is(err, tt.want) || tt.before != nil && calls != 0 || tt.before == nil && calls != 1 {
				t.Fatalf("read error = %v, calls = %d; want error %v", err, calls, tt.want)
			}
			testkit.Requiref(t, !(tt.want == nil && (got.Proof.Process != "process-1" || got.Proof.PodUID != "pod-uid" || got.Proof.ScopeKey != "global" ||
				got.Proof.WireVerified || got.Proof.Verified)), "unearned wire evidence or missing identity: %+v", got.Proof)
		})
	}
}
