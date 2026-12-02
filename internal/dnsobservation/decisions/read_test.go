package decisions

import (
	"context"
	"net/url"
	"testing"

	"fugue/internal/dnsserver"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestReadBindsDNSDecisionSnapshotAndReceipts(t *testing.T) {
	const node = "node-a"
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "system", Name: "resolver"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Ports: []corev1.ContainerPort{{ContainerPort: 53, Protocol: corev1.ProtocolUDP}},
		ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Port: intstr.FromInt(8080)},
		}},
	}}}}
	service := corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "system"}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{
		{TargetPort: intstr.FromInt(53), Protocol: corev1.ProtocolUDP},
	}}}
	for _, tc := range []struct {
		name          string
		change        func(*dnsserver.DNSDecisionSnapshot)
		wantRejection bool
	}{
		{name: "verified"},
		{"wrong node", func(s *dnsserver.DNSDecisionSnapshot) { s.NodeID = "other" }, true},
		{"wrong receipt", func(s *dnsserver.DNSDecisionSnapshot) { s.Receipts[0].NodeID = "other" }, true},
		{"unknown schema", func(s *dnsserver.DNSDecisionSnapshot) { s.Receipts[0].Schema = "unknown" }, true},
		{"too many receipts", func(s *dnsserver.DNSDecisionSnapshot) { s.Receipts = append(s.Receipts, s.Receipts[0]) }, true},
		{"oversized replay", func(s *dnsserver.DNSDecisionSnapshot) {
			s.Receipts[0].ReplayInput = make([]byte, dnsserver.DNSDecisionMaxBytes+1)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			read := func(_ context.Context, path string, out any, max int64) error {
				calls++
				u, err := url.Parse(path)
				if err != nil || u.Path != "/api/v1/namespaces/system/pods/resolver:8080/proxy/decisions" ||
					u.Query().Get("hostname") != "example.test" || u.Query().Get("decision_id") != "id" || u.Query().Get("limit") != "1" || max != 8<<20 {
					t.Fatalf("unexpected read bound: %s %d", path, max)
				}
				snapshot := out.(*dnsserver.DNSDecisionSnapshot)
				*snapshot = dnsserver.DNSDecisionSnapshot{NodeID: node, ProcessID: "process", Receipts: []dnsserver.DNSDecisionReceipt{{NodeID: node, Schema: dnsserver.DNSDecisionSchema}}}
				if tc.change != nil {
					tc.change(snapshot)
				}
				return nil
			}
			got, err := Read(t.Context(), read, pod, service, node, "example.test", "id", 1)
			if (err != nil) != tc.wantRejection || calls != 1 || (err != nil && len(got.Receipts) != 0) {
				t.Fatalf("unexpected result: calls=%d error=%v receipt count=%d", calls, err, len(got.Receipts))
			}
		})
	}
	if _, err := Read(t.Context(), func(context.Context, string, any, int64) error {
		t.Fatal("invalid Pod binding reached the production read adapter")
		return nil
	}, pod, corev1.Service{}, node, "", "", 1); err == nil {
		t.Fatal("unbound Service was accepted")
	}
}
