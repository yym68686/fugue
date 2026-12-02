package servingidentity

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestInspectPublicDNSBindsAndRechecksBackend(t *testing.T) {
	const ns = "platform-system-test"
	for _, tc := range []struct {
		name, change string
		status       int
		read         bool
	}{
		{"selected", "", http.StatusOK, true},
		{"foreign policy", "policy", http.StatusForbidden, false},
		{"replacement identity", "uid", http.StatusForbidden, false},
		{"standby", "selector", http.StatusConflict, false},
		{"ambiguous service", "ambiguous", http.StatusConflict, false},
		{"wrong endpoint", "endpoint", http.StatusConflict, false},
		{"partial inventory", "continue", http.StatusServiceUnavailable, false},
		{"metadata unavailable", "unavailable", http.StatusServiceUnavailable, false},
		{"pod replacement", "pod_recheck", http.StatusConflict, true},
		{"service change", "service_recheck", http.StatusConflict, true},
		{"slice change", "endpoints_recheck", http.StatusConflict, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var service corev1.Service
			// Independent transport publisher's canonical test digest.
			if err := json.Unmarshal([]byte(`{"metadata":{"name":"dns-public","namespace":"platform-system-test","uid":"service-uid","resourceVersion":"20","labels":{"app.kubernetes.io/managed-by":"fugue-dns-transport"},"annotations":{"transport.fugue.dev/generation":"1","transport.fugue.dev/digest":"sha256:cf21b9d48d0bc31d887311266983b968ae3a36d57a6175f7d965379da1251799"}},"spec":{"type":"ClusterIP","externalIPs":["192.0.2.10"],"externalTrafficPolicy":"Local","internalTrafficPolicy":"Local","publishNotReadyAddresses":false,"selector":{"app":"resolver"},"ports":[{"name":"dns-udp","protocol":"UDP","port":53,"targetPort":53},{"name":"dns-tcp","protocol":"TCP","port":53,"targetPort":53}]}}`), &service); err != nil {
				t.Fatal(err)
			}
			pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "resolver", UID: "pod-uid", ResourceVersion: "10", Labels: map[string]string{"app": "resolver"}, Annotations: map[string]string{ConsumerPolicyAnnotation: `{"version":"v1","component":"dns-server","scope_key":"global","artifact_kinds":["dns_answer_bundle"]}`}}, Spec: corev1.PodSpec{NodeName: "node-a", ServiceAccountName: "dns-account"}, Status: corev1.PodStatus{PodIP: "10.0.0.2", Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
			node := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid"}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Address: "192.0.2.10"}}}}
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "kubernetes:" + ns + ":dns-account:pod-uid", Component: model.PlatformConsumerComponentDNSServer, NodeID: node.Name, ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindDNSAnswerBundle}}
			endpoints := discoveryv1.EndpointSliceList{Items: []discoveryv1.EndpointSlice{{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "endpoints", UID: "slice-uid", ResourceVersion: "30", Labels: map[string]string{discoveryv1.LabelServiceName: service.Name}, OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: service.Name, UID: service.UID, Controller: ptr.To(true)}}}, AddressType: discoveryv1.AddressTypeIPv4, Ports: []discoveryv1.EndpointPort{{Name: ptr.To("dns-udp"), Protocol: ptr.To(corev1.ProtocolUDP), Port: ptr.To(int32(53))}, {Name: ptr.To("dns-tcp"), Protocol: ptr.To(corev1.ProtocolTCP), Port: ptr.To(int32(53))}}, Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.2"}, NodeName: ptr.To(node.Name), TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: ns, Name: pod.Name, UID: pod.UID}, Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}}}}}}
			switch tc.change {
			case "policy":
				delete(pod.Annotations, ConsumerPolicyAnnotation)
			case "uid":
				pod.UID = "other"
			case "selector":
				pod.Labels["app"] = "standby"
			case "endpoint":
				endpoints.Items[0].Endpoints[0].TargetRef.UID = "other"
			}
			var stages []string
			reads := DNSPublicReads{
				Metadata: func(_ context.Context, stage, path string, out any) error {
					stages = append(stages, stage)
					u, err := url.Parse(path)
					if err != nil || u.Query().Get("limit") != "256" {
						t.Fatalf("unbounded %s read", stage)
					}
					switch stage {
					case "pod_list":
						if u.Path != "/api/v1/namespaces/"+ns+"/pods" || u.Query().Get("fieldSelector") != "spec.nodeName=node-a,spec.serviceAccountName=dns-account" {
							t.Fatal("Pod selector is not bound to the credential")
						}
						list := out.(*corev1.PodList)
						list.Items = []corev1.Pod{pod}
						if tc.change == "continue" {
							list.Continue = "incomplete"
						}
					case "service_list":
						list := out.(*corev1.ServiceList)
						list.Items = []corev1.Service{service}
						if tc.change == "ambiguous" {
							list.Items = append(list.Items, service)
						}
					case "endpoints", "endpoints_recheck":
						list := out.(*discoveryv1.EndpointSliceList)
						*list = *endpoints.DeepCopy()
						if stage == "endpoints_recheck" && tc.change == stage {
							list.Items[0].ResourceVersion = "31"
						}
					default:
						t.Fatal("unexpected metadata stage")
					}
					return nil
				},
				Node: func(_ context.Context, name string, out *corev1.Node) error {
					stages = append(stages, "node")
					if name != node.Name {
						t.Fatal("wrong Node")
					}
					if tc.change == "unavailable" {
						return errors.New("metadata unavailable")
					}
					*out = node
					return nil
				},
				Revision: func(_ context.Context, stage, path, kind string, out *ObjectRevision) error {
					stages = append(stages, stage)
					switch kind {
					case "Pod":
						*out = ObjectRevision{pod.UID, pod.ResourceVersion}
					case "Service":
						*out = ObjectRevision{service.UID, service.ResourceVersion}
					default:
						t.Fatal("unexpected revision kind")
					}
					if tc.change == stage {
						out.ResourceVersion = "99"
					}
					return nil
				},
			}
			called := false
			status := InspectPublicDNS(t.Context(), ns, claims, false, reads, func(_ context.Context, p corev1.Pod, s corev1.Service, ready bool) int {
				called = true
				stages = append(stages, "read")
				if p.UID != pod.UID || s.UID != service.UID || !ready {
					t.Fatal("incorrect selected binding")
				}
				return http.StatusOK
			})
			if status != tc.status || called != tc.read {
				t.Fatalf("status=%d read=%t stages=%v", status, called, stages)
			}
			if tc.read && !reflect.DeepEqual(stages, []string{"pod_list", "node", "service_list", "endpoints", "read", "pod_recheck", "service_recheck", "endpoints_recheck"}) {
				t.Fatalf("did not bracket observation: %v", stages)
			}
		})
	}
}
