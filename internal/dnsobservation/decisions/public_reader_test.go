package decisions

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/model"
	"fugue/internal/observationkube"
	"fugue/internal/platformcontrol"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

func TestPublicDecisionReaderDiscardsUnboundEvidence(t *testing.T) {
	const ns = "platform-system-test"
	const base = "/api/v1/namespaces/" + ns
	const endpointPath = "/apis/discovery.k8s.io/v1/namespaces/" + ns + "/endpointslices"
	for _, tc := range []struct {
		name                 string
		wantProxy, wantProof bool
	}{
		{"selected", true, true},
		{"wrong credential", false, false},
		{"wrong policy", false, false},
		{"bad snapshot", true, false},
		{"pod replaced", true, false},
		{"service changed", true, false},
		{"endpoint changed", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var service corev1.Service
			if err := json.Unmarshal([]byte(`{"metadata":{"name":"dns-public","namespace":"platform-system-test","uid":"service-uid","resourceVersion":"20","labels":{"app.kubernetes.io/managed-by":"fugue-dns-transport"},"annotations":{"transport.fugue.dev/generation":"1","transport.fugue.dev/digest":"sha256:cf21b9d48d0bc31d887311266983b968ae3a36d57a6175f7d965379da1251799"}},"spec":{"type":"ClusterIP","externalIPs":["192.0.2.10"],"externalTrafficPolicy":"Local","internalTrafficPolicy":"Local","publishNotReadyAddresses":false,"selector":{"app":"resolver"},"ports":[{"name":"dns-udp","protocol":"UDP","port":53,"targetPort":53},{"name":"dns-tcp","protocol":"TCP","port":53,"targetPort":53}]}}`), &service); err != nil {
				t.Fatal(err)
			}
			pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "resolver", UID: "pod-uid", ResourceVersion: "10", Labels: map[string]string{"app": "resolver"}, Annotations: map[string]string{servingidentity.ConsumerPolicyAnnotation: `{"version":"v1","component":"dns-server","scope_key":"global","artifact_kinds":["dns_answer_bundle"]}`}}, Spec: corev1.PodSpec{NodeName: "node-a", ServiceAccountName: "dns-account", Containers: []corev1.Container{{Ports: []corev1.ContainerPort{{ContainerPort: 53, Protocol: corev1.ProtocolUDP}, {ContainerPort: 53, Protocol: corev1.ProtocolTCP}}, ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Port: intstr.FromInt(8080)}}}}}}, Status: corev1.PodStatus{PodIP: "10.0.0.2", Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
			node := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid"}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Address: "192.0.2.10"}}}}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "kubernetes:" + ns + ":dns-account:pod-uid", Component: model.PlatformConsumerComponentDNSServer, NodeID: node.Name, ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindDNSAnswerBundle}}
			endpoints := discoveryv1.EndpointSliceList{Items: []discoveryv1.EndpointSlice{{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "endpoints", UID: "slice-uid", ResourceVersion: "30", Labels: map[string]string{discoveryv1.LabelServiceName: service.Name}, OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: service.Name, UID: service.UID, Controller: ptr.To(true)}}}, AddressType: discoveryv1.AddressTypeIPv4, Ports: []discoveryv1.EndpointPort{{Name: ptr.To("dns-udp"), Protocol: ptr.To(corev1.ProtocolUDP), Port: ptr.To(int32(53))}, {Name: ptr.To("dns-tcp"), Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(int32(53))}}, Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.2"}, NodeName: ptr.To(node.Name), TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: ns, Name: pod.Name, UID: pod.UID}, Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}}}}}}
			if tc.name == "wrong credential" {
				claims.CredentialID = "kubernetes:" + ns + ":dns-account:other"
			}
			if tc.name == "wrong policy" {
				delete(pod.Annotations, servingidentity.ConsumerPolicyAnnotation)
			}
			proxyCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Error("observation wrote to cluster")
				}
				var out any
				switch r.URL.Path {
				case base + "/pods":
					if r.URL.Query().Get("fieldSelector") != "spec.nodeName=node-a,spec.serviceAccountName=dns-account" || r.URL.Query().Get("limit") != "256" {
						t.Error("unbound Pod inventory")
					}
					out = corev1.PodList{Items: []corev1.Pod{pod}}
				case "/api/v1/nodes/node-a":
					out = node
				case base + "/services":
					out = corev1.ServiceList{Items: []corev1.Service{service}}
				case endpointPath:
					snapshot := endpoints.DeepCopy()
					if proxyCalls > 0 && tc.name == "endpoint changed" {
						snapshot.Items[0].ResourceVersion = "31"
					}
					out = snapshot
				case base + "/pods/resolver":
					current := pod.DeepCopy()
					if proxyCalls > 0 && tc.name == "pod replaced" {
						current.UID = "other"
					}
					out = current
				case base + "/services/dns-public":
					current := service.DeepCopy()
					if proxyCalls > 0 && tc.name == "service changed" {
						current.ResourceVersion = "21"
					}
					out = current
				case base + "/pods/resolver:8080/proxy/decisions":
					proxyCalls++
					if r.URL.Query().Get("limit") != "16" {
						t.Error("unbounded decision read")
					}
					snapshot := dnsserver.DNSDecisionSnapshot{NodeID: node.Name, ProcessID: "process-a", Receipts: []dnsserver.DNSDecisionReceipt{{NodeID: node.Name, Schema: dnsserver.DNSDecisionSchema}}}
					if tc.name == "bad snapshot" {
						snapshot.NodeID = "other"
					}
					out = snapshot
				default:
					t.Errorf("unexpected read: %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if err := json.NewEncoder(w).Encode(out); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			reader, err := NewPublicReader(ns, observationkube.New(server.URL, server.Client()))
			if err != nil {
				t.Fatal(err)
			}
			// Candidate inspection must not fetch any decision data.
			status := reader.Inspect(t.Context(), claims)
			if proxyCalls != 0 || ((status == http.StatusOK) != tc.wantProxy) {
				t.Fatalf("inspect status=%d proxy calls=%d", status, proxyCalls)
			}
			before := time.Now().UTC()
			proof, err := reader.ReadSelected(t.Context(), claims)
			if (proxyCalls != 0) != tc.wantProxy || (err == nil) != tc.wantProof {
				t.Fatalf("proxy calls=%d err=%v", proxyCalls, err)
			}
			if tc.wantProof {
				if proof.PodUID != "pod-uid" || proof.ScopeKey != "global" || proof.Snapshot.ProcessID != "process-a" || proof.EvaluatedAt.Before(before) {
					t.Fatalf("unbound proof: %+v", proof)
				}
			} else if proof.PodUID != "" || proof.ScopeKey != "" || proof.Snapshot.ProcessID != "" || !proof.EvaluatedAt.IsZero() {
				t.Fatalf("rejected read leaked evidence: %+v", proof)
			}
		})
	}
}
