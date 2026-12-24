package kube

import (
	"context"
	"fmt"
	"strings"
	"testing"

	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRetirementChecksStablePostgresEndpoint(t *testing.T) {
	v := sc.RetainedCopy{Operation: "op", Source: sc.LegacySource{ServiceID: "database", Cluster: "old", Namespace: "tenant", OwnerUID: "old-uid", EndpointUID: "endpoint", SystemID: "1234567890123456789"}}
	name := sc.PostgresTarget(v.Operation)
	v.Claim = name + "-1"
	for _, issue := range []string{"", "old-restarted", "unfenced", "old-service", "stale-endpoint", "other-db", "replaced", "unknown"} {
		t.Run(issue, func(t *testing.T) {
			get := func(_ context.Context, path string, out any) error {
				switch {
				case strings.HasSuffix(path, "/clusters/old"):
					old := out.(*postgresOwner)
					old.Metadata.UID = "old-uid"
					old.Metadata.Annotations = map[string]string{"cnpg.io/reconciliationLoop": "disabled", "cnpg.io/hibernation": "on", "cnpg.io/fencedInstances": `["*"]`}
					if issue == "old-restarted" {
						old.Status.Ready = 1
					}
					if issue == "unfenced" {
						delete(old.Metadata.Annotations, "cnpg.io/fencedInstances")
					}
					if issue == "replaced" {
						old.Metadata.UID = "foreign"
					}
				case strings.HasSuffix(path, "/clusters/"+name):
					current := out.(*postgresOwner)
					current.Metadata.Name = name
					current.Status.SystemID = v.Source.SystemID
					current.Status.Primary = v.Claim
					current.Status.Ready = 1
					if issue == "other-db" {
						current.Status.SystemID = "123"
					}
				case strings.HasSuffix(path, "/services"):
					svc := corev1.Service{ObjectMeta: metav1.ObjectMeta{UID: "endpoint"}}
					svc.Spec.Selector = map[string]string{"cnpg.io/cluster": name, "cnpg.io/instanceRole": "primary"}
					if issue == "old-service" {
						svc.Spec.Selector["cnpg.io/cluster"] = "old"
					}
					if issue == "stale-endpoint" {
						svc.UID = "changed"
					}
					if issue == "unknown" {
						return fmt.Errorf("unavailable")
					}
					out.(*corev1.ServiceList).Items = []corev1.Service{svc}
				default:
					t.Fatal(path)
				}
				return nil
			}
			if ok := postgresCutover(t.Context(), get, v); ok != (issue == "") {
				t.Fatal("unexpected PostgreSQL retirement decision", ok)
			}
		})
	}
}
