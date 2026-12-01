//go:build !fugue_native_control

package api

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The migration still verifies deployed legacy manifests here. Native API
// private-DNS behavior is tested separately with live object fixtures.
func TestDeclaredPrivateDNSServicesMatchExecutorIdentityAndDigest(t *testing.T) {
	var registry struct {
		Components []struct {
			ManifestPath string `json:"manifestPath"`
		} `json:"components"`
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "releases", "components.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &registry); err != nil {
		t.Fatal(err)
	}
	seenMembers, seenClaims := map[string]bool{}, map[string]bool{}
	count := 0
	for _, component := range registry.Components {
		manifest := component.ManifestPath
		raw, err := os.ReadFile(filepath.Join("..", "..", manifest))
		if err != nil {
			t.Fatal(err)
		}
		var list struct {
			Items []json.RawMessage `json:"items"`
		}
		if json.Unmarshal(raw, &list) != nil {
			t.Fatal("invalid manifest")
		}
		var deployments []appsv1.Deployment
		var services []corev1.Service
		for _, item := range list.Items {
			var meta metav1.TypeMeta
			json.Unmarshal(item, &meta)
			switch meta.Kind {
			case "Deployment":
				var d appsv1.Deployment
				if err := json.Unmarshal(item, &d); err != nil {
					t.Fatalf("invalid Deployment in %s: %v", manifest, err)
				}
				deployments = append(deployments, d)
			case "Service":
				var s corev1.Service
				if json.Unmarshal(item, &s) != nil {
					t.Fatal("invalid Service")
				}
				if s.Labels["app.kubernetes.io/managed-by"] == dnsPrivateTransportManager {
					services = append(services, s)
				}
			}
		}
		for _, svc := range services {
			count++
			var owner *corev1.Pod
			for _, d := range deployments {
				pod := &corev1.Pod{ObjectMeta: d.Spec.Template.ObjectMeta, Spec: d.Spec.Template.Spec}
				pod.Namespace = d.Namespace
				pod.Spec.NodeName = pod.Spec.NodeSelector["kubernetes.io/hostname"]
				if dnsServiceSelectsPod(svc, *pod) {
					if owner != nil {
						t.Fatal("ambiguous private DNS executor")
					}
					owner = pod
				}
			}
			if owner == nil || owner.Spec.NodeName == "" || owner.Spec.HostNetwork || owner.Annotations["fugue.pro/authority-transition-role"] != "isolated-candidate" {
				t.Fatal("private DNS executor is not independently declared")
			}
			policy, valid := decodePlatformConsumerIdentityPolicy(owner.Annotations[platformConsumerIdentityAnnotation])
			if !valid || policy.Component != model.PlatformConsumerComponentDNSServer || policy.AuthorityID == "" || policy.ScopeKey != platformconfig.AuthorityCellScope(policy.AuthorityID) {
				t.Fatal("private DNS component identity differs")
			}
			svc.UID, svc.ResourceVersion = "observed-service", "1"
			if !validDNSPrivateTransport(svc, owner.Namespace, policy.AuthorityID, owner.Spec.NodeName) {
				t.Fatal("private DNS declaration differs from transport digest/identity", manifest)
			}
			if _, ok := dnsBackendObservationPort(*owner, svc); !ok {
				t.Fatal("private DNS observation has no unique socket owner")
			}
			member := policy.ScopeKey + "/" + owner.Spec.NodeName
			if seenMembers[member] {
				t.Fatal("duplicate private DNS member")
			}
			seenMembers[member] = true
			stateClaims := 0
			for _, v := range owner.Spec.Volumes {
				if v.PersistentVolumeClaim != nil {
					stateClaims++
					claim := owner.Namespace + "/" + v.PersistentVolumeClaim.ClaimName
					if seenClaims[claim] {
						t.Fatal("private DNS executors share mutable recovery state")
					}
					seenClaims[claim] = true
				}
			}
			if stateClaims != 1 {
				t.Fatal("private DNS requires one independent recovery PVC")
			}
		}
	}
	if count == 0 {
		t.Fatal("no private DNS declaration was exercised")
	}
}
