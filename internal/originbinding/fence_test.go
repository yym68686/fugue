package originbinding

import (
	"testing"
	"time"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestServiceLeaseSurvivesDeletionAndRejectsReissuance(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		UID: "original", ResourceVersion: "2", Finalizers: []string{"fixture.test/unrelated"},
		Annotations: map[string]string{"fixture.test/note": "preserved"},
	}}
	issued, until, change, err := Reserve(service, now)
	testkit.Requiref(t, !(err != nil || change == nil || change.UID != "original" || change.ResourceVersion != "2" ||
		change.Annotations["fixture.test/note"] != "preserved" || until.Sub(issued) != MaxLifetime), "reserve: %v, %+v", err, change)
	service.Finalizers = change.Finalizers
	service.Annotations[ServiceLeaseUntil] = until.Format(time.RFC3339Nano)
	service.ResourceVersion = "3"
	if _, _, next, err := Reserve(service, now); err != nil || next != nil {
		t.Fatalf("same renewal bucket wrote again: %+v, %v", next, err)
	}
	_, renewed, next, err := Reserve(service, issued.Add(RenewalStep))
	testkit.Requiref(t, !(err != nil || next == nil || !renewed.After(until)), "renewal: %+v, %v", next, err)
	service.Annotations[ServiceLeaseUntil] = renewed.Format(time.RFC3339Nano)
	deleted := metav1.NewTime(now.Add(time.Minute))
	service.DeletionTimestamp = &deleted
	service.ResourceVersion = "4"
	if _, _, next, err := Reserve(service, now.Add(2*time.Minute)); err == nil || next != nil {
		t.Fatal("deleting service renewed old authority")
	}
	if removal, err := Release(service, renewed.Add(ClockMargin-time.Nanosecond)); err != nil || removal != nil {
		t.Fatalf("released before the last issued lease drained: %+v, %v", removal, err)
	}
	removal, err := Release(service, renewed.Add(ClockMargin))
	testkit.Requiref(t, !(err != nil || removal == nil || removal.UID != "original" || removal.ResourceVersion != "4" || removal.Until != nil ||
		len(removal.Finalizers) != 1 || removal.Finalizers[0] != "fixture.test/unrelated"), "release after all leases expired: %+v, %v", removal, err)
	delete(service.Annotations, ServiceLeaseUntil)
	if removal, err := Release(service, renewed.Add(time.Hour)); err == nil || removal != nil {
		t.Fatal("lost lease history allowed allocator release")
	}
}

func TestInspectServiceRejectsUnsupportedTargets(t *testing.T) {
	nodeLocal := corev1.ServiceInternalTrafficPolicyLocal
	for name, mutate := range map[string]func(*corev1.Service){
		"headless":            func(s *corev1.Service) { s.Spec.ClusterIP = corev1.ClusterIPNone },
		"external":            func(s *corev1.Service) { s.Spec.Type = corev1.ServiceTypeExternalName },
		"external IP":         func(s *corev1.Service) { s.Spec.ExternalIPs = []string{"192.0.2.1"} },
		"node local":          func(s *corev1.Service) { s.Spec.InternalTrafficPolicy = &nodeLocal },
		"selectorless":        func(s *corev1.Service) { s.Spec.Selector = nil },
		"UDP":                 func(s *corev1.Service) { s.Spec.Ports[0].Protocol = corev1.ProtocolUDP },
		"invalid primary VIP": func(s *corev1.Service) { s.Spec.ClusterIPs = []string{"10.43.0.11"} },
		"publishes unready":   func(s *corev1.Service) { s.Spec.PublishNotReadyAddresses = true },
		"protected eligible":  func(s *corev1.Service) {},
	} {
		t.Run(name, func(t *testing.T) {
			s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{UID: "service", ResourceVersion: "1"}, Spec: corev1.ServiceSpec{
				Type: corev1.ServiceTypeClusterIP, ClusterIP: "10.43.0.10", ClusterIPs: []string{"10.43.0.10"},
				Selector: map[string]string{"app": "fixture"}, Ports: []corev1.ServicePort{{Port: 8080, Protocol: corev1.ProtocolTCP}},
			}}
			mutate(s)
			if ip, err := InspectService(s, 8080); (err == nil) != (name == "protected eligible") || err == nil && ip.String() != "10.43.0.10" {
				t.Fatalf("inspect: %v %v", ip, err)
			}
		})
	}
}
