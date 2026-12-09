package kubeauth

import (
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"strings"
	"testing"
)

func TestKubernetesObservationSiteUsesOnlyFixedNames(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://control.invalid/api/v1/pods", nil)
	for site, want := range map[ObservationSite]string{
		ObservePublicFront: "public_front", ObserveDNSBackend: "dns_backend", ObserveNodePodInventory: "node_pod_inventory",
		ObserveAgentCapacity: "agent_capacity", ObserveEdgeNetworkCapacity: "edge_network_capacity",
		ObserveNodeInventoryStats: "node_inventory_stats", ObserveDNSRuntimeFacts: "dns_runtime_facts", 255: "",
	} {
		at := req.WithContext(WithObservationSite(req.Context(), site))
		if got := classifyRequest(at).CallSite; got != want {
			t.Fatalf("site %d got %q, want %q", site, got, want)
		}
	}
}

func TestKubernetesObservationClassifiesWithoutObjectOrQueryValues(t *testing.T) {
	for _, row := range []struct {
		path, resource, cache               string
		single, namespaced, watch, selector bool
	}{
		{"/api/v1/pods?resourceVersion=0", "pods", "any", false, false, false, false},
		{"/apis/apps/v1/namespaces/private-ns/deployments/private-app?labelSelector=secret%3Dprivate-selector", "deployments", "unspecified", true, true, false, true},
		{"/api/v1/namespaces/private-ns/pods?resourceVersion=private-revision&watch=true", "pods", "revision", false, true, true, false},
		{"/api/v1/secrets?resourceVersion=", "secrets", "latest", false, false, false, false},
		{"/healthz?token=private-token", "other", "unspecified", false, false, false, false},
	} {
		req, _ := http.NewRequest("GET", "https://control.invalid"+row.path, nil)
		got := classifyRequest(req)
		raw, _ := json.Marshal(got)
		testkit.Requiref(t, !strings.Contains(string(raw), "private-"), "observation leaked request values: %s", raw)
		testkit.Requiref(t, !(got.Resource != row.resource || got.CacheMode != row.cache || got.SingleObject != row.single || got.Namespaced != row.namespaced || got.Watch != row.watch || got.LabelSelector != row.selector), "incorrect classification: %+v", got)
	}
}

func TestKubernetesObservationDistinguishesProxyAndMetadataRequests(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://control.invalid/api/v1/nodes/private-node/proxy/private-path?token=private-token", nil)
	if got := classifyRequest(req); got.Resource != "nodes" || got.Subresource != "proxy" || got.MetadataOnly {
		t.Fatalf("proxy classification: %+v", got)
	}
	req, _ = http.NewRequest("GET", "https://control.invalid/api/v1/namespaces/private-ns/secrets", nil)
	req.Header.Set("Accept", "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1,application/json;q=0.9")
	if got := classifyRequest(req); !got.MetadataOnly || got.Subresource != "" || got.SingleObject {
		t.Fatalf("metadata classification: %+v", got)
	}
}
