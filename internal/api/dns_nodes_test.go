package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDNSHeartbeatRegistersInventoryAndAdminList(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	heartbeat := httptest.NewRecorder()
	body := map[string]any{
		"dns_node_id":        "dns-us-1",
		"edge_group_id":      "edge-group-country-us",
		"public_ipv4":        "203.0.113.10",
		"mesh_ip":            "100.64.0.10",
		"zone":               "dns.fugue.pro",
		"dns_bundle_version": "dnsgen_first",
		"record_count":       40,
		"cache_status":       "ready",
		"query_count":        12,
		"query_error_count":  1,
		"udp_addr":           ":53",
		"tcp_addr":           ":53",
		"udp_listen":         true,
		"tcp_listen":         true,
		"status":             model.EdgeHealthHealthy,
		"healthy":            true,
	}
	payload, err := json.Marshal(body)
	mustNoErr(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/dns/heartbeat?token=edge-secret", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	server.Handler().ServeHTTP(heartbeat, req)
	mustStatus(t, heartbeat, http.StatusOK)
	var heartbeatResponse struct {
		Node     model.DNSNode `json:"node"`
		Accepted bool          `json:"accepted"`
	}
	mustDecodeJSON(t, heartbeat, &heartbeatResponse)
	testkit.Requiref(t, !(!heartbeatResponse.Accepted ||
		heartbeatResponse.Node.ID != "dns-us-1" ||
		heartbeatResponse.Node.EdgeGroupID != "edge-group-country-us" ||
		heartbeatResponse.Node.Zone != "dns.fugue.pro" ||
		heartbeatResponse.Node.DNSBundleVersion != "dnsgen_first" ||
		heartbeatResponse.Node.RecordCount != 40 ||
		heartbeatResponse.Node.QueryCount != 12 ||
		heartbeatResponse.Node.LastHeartbeatAt == nil), "unexpected heartbeat response: %+v", heartbeatResponse)

	list := mustJSONRequest(t, server, http.MethodGet, "/v1/dns/nodes", platformAdminKey, nil, http.StatusOK)
	var listResponse struct {
		Nodes []model.DNSNode `json:"nodes"`
	}
	mustDecodeJSON(t, list, &listResponse)
	testkit.Requiref(t, !(len(listResponse.Nodes) != 1 || listResponse.Nodes[0].ID != "dns-us-1"), "unexpected dns node list: %+v", listResponse.Nodes)

	get := mustJSONRequest(t, server, http.MethodGet, "/v1/dns/nodes/dns-us-1", platformAdminKey, nil, http.StatusOK)
	var getResponse struct {
		Node model.DNSNode `json:"node"`
	}
	mustDecodeJSON(t, get, &getResponse)
	testkit.Requiref(t, !(getResponse.Node.ID != "dns-us-1" || !getResponse.Node.UDPListen || !getResponse.Node.TCPListen), "unexpected dns node get response: %+v", getResponse)
}

func TestDNSHeartbeatDiscoversPublicEndpointFromClusterNode(t *testing.T) {
	t.Parallel()

	_, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	server.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{
		node: model.ClusterNode{
			Name:       "vps-591f4447",
			InternalIP: "100.64.0.10",
			PublicIP:   "15.204.94.71",
		},
		countryCode: "US",
	}})

	heartbeat := httptest.NewRecorder()
	body := map[string]any{
		"dns_node_id":        "vps-591f4447",
		"edge_group_id":      "edge-group-country-us",
		"zone":               "fugue.pro",
		"dns_bundle_version": "dnsgen_first",
		"record_count":       40,
		"cache_status":       "ready",
		"udp_addr":           ":53",
		"tcp_addr":           ":53",
		"udp_listen":         true,
		"tcp_listen":         true,
		"status":             model.EdgeHealthHealthy,
		"healthy":            true,
	}
	payload, err := json.Marshal(body)
	mustNoErr(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/dns/heartbeat?token=edge-secret", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	server.Handler().ServeHTTP(heartbeat, req)
	mustStatus(t, heartbeat, http.StatusOK)
	var heartbeatResponse struct {
		Node model.DNSNode `json:"node"`
	}
	mustDecodeJSON(t, heartbeat, &heartbeatResponse)
	testkit.Requiref(t, !(heartbeatResponse.Node.PublicIPv4 != "15.204.94.71" || heartbeatResponse.Node.MeshIP != "100.64.0.10"), "expected cluster node endpoint discovery, got %+v", heartbeatResponse.Node)
}

func TestDNSDelegationPreflightPassesWithTwoHealthyNodes(t *testing.T) {
	t.Parallel()

	storeState, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := time.Now().UTC()
	for _, node := range []model.DNSNode{
		{
			ID:               "dns-us-1",
			EdgeGroupID:      "edge-group-country-us",
			PublicIPv4:       "203.0.113.10",
			Zone:             "fugue.pro",
			Status:           model.EdgeHealthHealthy,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_us",
			RecordCount:      40,
			CacheStatus:      "ready",
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
		{
			ID:               "dns-eu-1",
			EdgeGroupID:      "edge-group-country-de",
			PublicIPv4:       "203.0.113.20",
			Zone:             "fugue.pro",
			Status:           model.EdgeHealthHealthy,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_de",
			RecordCount:      40,
			CacheStatus:      "ready",
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
	} {
		if _, err := storeState.UpdateDNSHeartbeat(node); err != nil {
			t.Fatalf("update dns heartbeat fixture: %v", err)
		}
	}

	kubeServer := newDNSPreflightKubeServer(t, []string{"dns-us-1", "dns-eu-1"})
	defer kubeServer.Close()
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}
	server.dnsDelegationProbe = func(_ context.Context, node model.DNSNode, _, _ string) dnsDelegationProbeResult {
		return dnsDelegationProbeResult{
			UDP53Reachable: true,
			TCP53Reachable: true,
			ProbeAnswers:   []string{node.PublicIPv4},
		}
	}
	server.dnsParentNSLookup = func(_ context.Context, _ string) ([]string, error) {
		return []string{"current-parent.example"}, nil
	}

	seedVerifiedDNSDelegationFixture(t, server, "fugue.pro")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/dns/delegation/preflight", platformAdminKey, nil, http.StatusOK)
	var response model.DNSDelegationPreflightResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(!response.Pass || response.HealthyNodeCount != 2 ||
		!strings.Contains(response.DNSBundleVersion, "edge-group-country-us=dnsgen_us") ||
		!strings.Contains(response.DNSBundleVersion, "edge-group-country-de=dnsgen_de")), "expected passing preflight, got %+v", response)
	testkit.Requiref(t, !(len(response.DelegationPlan.PlannedARecords) != 2 || len(response.DelegationPlan.PlannedNSRecords) != 2), "expected ns1/ns2 plan, got %+v", response.DelegationPlan)
	testkit.Requiref(t, strings.HasPrefix(response.DelegationPlan.PlannedARecords[0].Name, "ns1."), "expected ns1 A record first, got %+v", response.DelegationPlan.PlannedARecords)
}

func TestDNSDelegationPreflightUsesPhysicalNodeIDForExtraZoneNodes(t *testing.T) {
	t.Parallel()

	storeState, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := time.Now().UTC()
	for _, node := range []model.DNSNode{
		{
			ID:               "vps-591f4447--zone-oaix-cc",
			PhysicalNodeID:   "vps-591f4447",
			EdgeGroupID:      "edge-group-country-us",
			PublicIPv4:       "203.0.113.10",
			Zone:             "oaix.cc",
			Status:           model.EdgeHealthHealthy,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_us",
			RecordCount:      40,
			CacheStatus:      "ready",
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
		{
			ID:               "vps-84c8f0a9--zone-oaix-cc",
			PhysicalNodeID:   "vps-84c8f0a9",
			EdgeGroupID:      "edge-group-country-de",
			PublicIPv4:       "203.0.113.20",
			Zone:             "oaix.cc",
			Status:           model.EdgeHealthHealthy,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_de",
			RecordCount:      40,
			CacheStatus:      "ready",
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
	} {
		if _, err := storeState.UpdateDNSHeartbeat(node); err != nil {
			t.Fatalf("update dns heartbeat fixture: %v", err)
		}
	}

	kubeServer := newDNSPreflightKubeServer(t, []string{"vps-591f4447", "vps-84c8f0a9"})
	defer kubeServer.Close()
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}
	server.dnsDelegationProbe = func(_ context.Context, node model.DNSNode, _, _ string) dnsDelegationProbeResult {
		return dnsDelegationProbeResult{
			UDP53Reachable: true,
			TCP53Reachable: true,
			ProbeAnswers:   []string{node.PublicIPv4},
		}
	}
	server.dnsParentNSLookup = func(_ context.Context, _ string) ([]string, error) {
		return []string{"current-parent.example"}, nil
	}

	seedVerifiedDNSDelegationFixture(t, server, "oaix.cc")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/dns/delegation/preflight?zone=oaix.cc", platformAdminKey, nil, http.StatusOK)
	var response model.DNSDelegationPreflightResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(!response.Pass || response.HealthyNodeCount != 2), "expected extra zone nodes to pass via physical_node_id, got %+v", response)
	for _, node := range response.Nodes {
		testkit.Requiref(t, !(node.PhysicalNodeID == "" || node.PhysicalNodeID == node.DNSNodeID || !node.KubernetesNodeKnown), "expected node check to expose physical node identity and known kube node, got %+v", node)
	}
}

func TestDNSDelegationPreflightAllowsServingDegradedStaleCache(t *testing.T) {
	t.Parallel()

	storeState, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := time.Now().UTC()
	for _, node := range []model.DNSNode{
		{
			ID:               "dns-us-1",
			EdgeGroupID:      "edge-group-country-us",
			PublicIPv4:       "203.0.113.10",
			Zone:             "fugue.pro",
			Status:           model.EdgeHealthDegraded,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_us",
			RecordCount:      40,
			CacheStatus:      "stale",
			BundleSyncErrors: 12,
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
		{
			ID:               "dns-eu-1",
			EdgeGroupID:      "edge-group-country-de",
			PublicIPv4:       "203.0.113.20",
			Zone:             "fugue.pro",
			Status:           model.EdgeHealthDegraded,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_de",
			RecordCount:      40,
			CacheStatus:      "stale",
			BundleSyncErrors: 24,
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
	} {
		if _, err := storeState.UpdateDNSHeartbeat(node); err != nil {
			t.Fatalf("update dns heartbeat fixture: %v", err)
		}
	}

	kubeServer := newDNSPreflightKubeServer(t, []string{"dns-us-1", "dns-eu-1"})
	defer kubeServer.Close()
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}
	server.dnsDelegationProbe = func(_ context.Context, node model.DNSNode, _, _ string) dnsDelegationProbeResult {
		return dnsDelegationProbeResult{
			UDP53Reachable: true,
			TCP53Reachable: true,
			ProbeAnswers:   []string{node.PublicIPv4},
		}
	}
	server.dnsParentNSLookup = func(_ context.Context, _ string) ([]string, error) {
		return []string{"current-parent.example"}, nil
	}

	seedVerifiedDNSDelegationFixture(t, server, "fugue.pro")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/dns/delegation/preflight", platformAdminKey, nil, http.StatusOK)
	var response model.DNSDelegationPreflightResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(!response.Pass || response.HealthyNodeCount != 2), "expected serving degraded DNS nodes to pass preflight, got %+v", response)
	for _, node := range response.Nodes {
		testkit.Requiref(t, !(!node.Pass || !strings.Contains(node.Message, "degraded")), "expected degraded serving node to pass with diagnostic message, got %+v", node)
	}
}

func TestDNSDelegationPlanUsesStaticNameserverRecords(t *testing.T) {
	t.Parallel()

	hint := dnsDelegationPlanHints("fugue.pro", []model.EdgeDNSRecord{
		{
			Name:       "fugue.pro",
			Type:       model.EdgeDNSRecordTypeNS,
			Values:     []string{"ns2.dns.fugue.pro.", "ns1.dns.fugue.pro."},
			RecordKind: model.EdgeDNSRecordKindProtected,
		},
		{
			Name:       "ns1.dns.fugue.pro",
			Type:       model.EdgeDNSRecordTypeA,
			Values:     []string{"203.0.113.10"},
			RecordKind: model.EdgeDNSRecordKindProtected,
		},
		{
			Name:       "ns2.dns.fugue.pro",
			Type:       model.EdgeDNSRecordTypeA,
			Values:     []string{"203.0.113.20"},
			RecordKind: model.EdgeDNSRecordKindProtected,
		},
	}, nil)
	plan := buildDNSDelegationPlan("fugue.pro", []model.DNSDelegationNodeCheck{
		{
			DNSNodeID: "dns-eu-1",
			Pass:      true,
			PublicIP:  "203.0.113.20",
		},
		{
			DNSNodeID: "dns-us-1",
			Pass:      true,
			PublicIP:  "203.0.113.10",
		},
	}, []string{"current-parent.example"}, hint)

	testkit.Requiref(t, !(len(plan.PlannedARecords) != 2 || len(plan.PlannedNSRecords) != 2), "expected two planned A and NS records, got %+v", plan)
	if got := plan.PlannedARecords[0]; got.Name != "ns1.dns.fugue.pro" || len(got.Values) != 1 || got.Values[0] != "203.0.113.10" {
		t.Fatalf("expected ns1 to keep the static US glue target, got %+v", got)
	}
	if got := plan.PlannedARecords[1]; got.Name != "ns2.dns.fugue.pro" || len(got.Values) != 1 || got.Values[0] != "203.0.113.20" {
		t.Fatalf("expected ns2 to keep the static EU glue target, got %+v", got)
	}
	testkit.Requiref(t, !(plan.PlannedNSRecords[0].Values[0] != "ns1.dns.fugue.pro" || plan.PlannedNSRecords[1].Values[0] != "ns2.dns.fugue.pro"), "expected static NS hostnames in plan, got %+v", plan.PlannedNSRecords)
}

func TestDNSDelegationPlanUsesPublicNameserversWithoutVanityGlue(t *testing.T) {
	t.Parallel()

	hint := dnsDelegationPlanHints("oaix.cc", []model.EdgeDNSRecord{
		{
			Name:       "ns1.dns.fugue.pro",
			Type:       model.EdgeDNSRecordTypeA,
			Values:     []string{"203.0.113.10"},
			RecordKind: model.EdgeDNSRecordKindProtected,
		},
		{
			Name:       "ns2.dns.fugue.pro",
			Type:       model.EdgeDNSRecordTypeA,
			Values:     []string{"203.0.113.20"},
			RecordKind: model.EdgeDNSRecordKindProtected,
		},
	}, []string{"ns1.dns.fugue.pro.", "ns2.dns.fugue.pro."})
	plan := buildDNSDelegationPlan("oaix.cc", []model.DNSDelegationNodeCheck{
		{
			DNSNodeID: "dns-eu-1",
			Pass:      true,
			PublicIP:  "203.0.113.20",
		},
		{
			DNSNodeID: "dns-us-1",
			Pass:      true,
			PublicIP:  "203.0.113.10",
		},
	}, []string{"current-parent.example"}, hint)

	testkit.Requiref(t, len(plan.PlannedARecords) == 0, "expected no child-zone glue for public nameservers outside oaix.cc, got %+v", plan.PlannedARecords)
	testkit.Requiref(t, len(plan.PlannedNSRecords) == 2, "expected two planned NS records, got %+v", plan)
	if got := plan.PlannedNSRecords[0].Values[0]; got != "ns1.dns.fugue.pro" {
		t.Fatalf("expected first planned NS to use public ns1, got %q", got)
	}
	if got := plan.PlannedNSRecords[1].Values[0]; got != "ns2.dns.fugue.pro" {
		t.Fatalf("expected second planned NS to use public ns2, got %q", got)
	}
	for _, record := range plan.RollbackDeleteRecords {
		if record.Type == "A" && strings.HasSuffix(record.Name, ".oaix.cc") {
			t.Fatalf("expected rollback not to include vanity child-zone glue, got %+v", plan.RollbackDeleteRecords)
		}
	}
}

func TestDNSDelegationPreflightFailsWhenSameEdgeGroupReportsDifferentBundleVersions(t *testing.T) {
	t.Parallel()

	storeState, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := time.Now().UTC()
	for _, node := range []model.DNSNode{
		{
			ID:               "dns-us-1",
			EdgeGroupID:      "edge-group-country-us",
			PublicIPv4:       "203.0.113.10",
			Zone:             "dns.fugue.pro",
			Status:           model.EdgeHealthHealthy,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_old",
			RecordCount:      40,
			CacheStatus:      "ready",
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
		{
			ID:               "dns-us-2",
			EdgeGroupID:      "edge-group-country-us",
			PublicIPv4:       "203.0.113.20",
			Zone:             "dns.fugue.pro",
			Status:           model.EdgeHealthHealthy,
			Healthy:          true,
			DNSBundleVersion: "dnsgen_new",
			RecordCount:      40,
			CacheStatus:      "ready",
			UDPAddr:          ":53",
			TCPAddr:          ":53",
			UDPListen:        true,
			TCPListen:        true,
			LastSeenAt:       &now,
		},
	} {
		if _, err := storeState.UpdateDNSHeartbeat(node); err != nil {
			t.Fatalf("update dns heartbeat fixture: %v", err)
		}
	}

	kubeServer := newDNSPreflightKubeServer(t, []string{"dns-us-1", "dns-us-2"})
	defer kubeServer.Close()
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}
	server.dnsDelegationProbe = func(_ context.Context, node model.DNSNode, _, _ string) dnsDelegationProbeResult {
		return dnsDelegationProbeResult{
			UDP53Reachable: true,
			TCP53Reachable: true,
			ProbeAnswers:   []string{node.PublicIPv4},
		}
	}
	server.dnsParentNSLookup = func(_ context.Context, _ string) ([]string, error) {
		return []string{"current-parent.example"}, nil
	}

	seedVerifiedDNSDelegationFixture(t, server, "fugue.pro")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/dns/delegation/preflight", platformAdminKey, nil, http.StatusOK)
	var response model.DNSDelegationPreflightResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !response.Pass, "expected preflight to fail on same-group bundle version mismatch, got %+v", response)
	assertDNSPreflightCheck(t, response.Checks, "dns_bundle_version_stable", false)
}

func TestScopedEdgeTokenAllowsSameGroupDNSHeartbeat(t *testing.T) {
	t.Parallel()

	storeState, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	_, token, err := storeState.CreateEdgeNodeToken(model.EdgeNode{
		ID:          "dns-us-1",
		EdgeGroupID: "edge-group-country-us",
		Status:      model.EdgeHealthUnknown,
	})
	mustNoErr(t, err)

	body, _ := json.Marshal(map[string]any{
		"dns_node_id":   "dns-us-2",
		"edge_group_id": "edge-group-country-us",
		"zone":          "dns.fugue.pro",
		"status":        model.EdgeHealthHealthy,
		"healthy":       true,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/dns/heartbeat?token="+token, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	mustStatus(t, recorder, http.StatusOK)

	forbiddenBody, _ := json.Marshal(map[string]any{
		"dns_node_id":   "dns-hk-1",
		"edge_group_id": "edge-group-country-hk",
		"zone":          "dns.fugue.pro",
		"status":        model.EdgeHealthHealthy,
		"healthy":       true,
	})
	forbiddenReq := httptest.NewRequest(http.MethodPost, "/v1/dns/heartbeat?token="+token, bytes.NewReader(forbiddenBody))
	forbiddenReq.Header.Set("Content-Type", "application/json")
	forbiddenRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(forbiddenRecorder, forbiddenReq)
	mustStatus(t, forbiddenRecorder, http.StatusForbidden)
}

func TestScopedEdgeTokenRestrictsDNSZone(t *testing.T) {
	t.Parallel()

	storeState, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	_, token, err := storeState.CreateEdgeNodeToken(model.EdgeNode{
		ID:          "dns-us-1",
		EdgeGroupID: "edge-group-country-us",
		Status:      model.EdgeHealthUnknown,
	})
	mustNoErr(t, err)
	if _, err := storeState.UpdateDNSHeartbeat(model.DNSNode{
		ID:          "dns-us-1",
		EdgeGroupID: "edge-group-country-us",
		Zone:        "dns.fugue.pro",
		Status:      model.EdgeHealthHealthy,
		Healthy:     true,
	}); err != nil {
		t.Fatalf("seed dns node: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/edge/dns?token="+token+"&dns_node_id=dns-us-1&edge_group_id=edge-group-country-us&zone=other.example&answer_ip=203.0.113.10", nil)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	mustStatus(t, recorder, http.StatusForbidden)
}

func assertDNSPreflightCheck(t *testing.T, checks []model.DNSDelegationPreflightCheck, name string, pass bool) {
	t.Helper()
	for _, check := range checks {
		if check.Name == name {
			testkit.Requiref(t, check.Pass == pass, "expected check %s pass=%v, got %+v", name, pass, check)
			return
		}
	}
	t.Fatalf("expected check %s in %+v", name, checks)
}

func newDNSPreflightKubeServer(t *testing.T, nodeNames []string) *httptest.Server {
	t.Helper()
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Helper()
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/pods" {
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && strings.HasSuffix(r.URL.Path, "/proxy/stats/summary") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"node": map[string]any{
					"nodeName": strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"), "/proxy/stats/summary"),
					"cpu":      map[string]any{"usageNanoCores": 100_000_000},
					"memory":   map[string]any{"workingSetBytes": 256 * 1024 * 1024},
					"fs": map[string]any{
						"capacityBytes": 20 * 1024 * 1024 * 1024,
						"usedBytes":     2 * 1024 * 1024 * 1024,
					},
				},
			})
			return
		}
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/nodes" {
			http.NotFound(w, r)
			return
		}
		items := make([]map[string]any, 0, len(nodeNames))
		for _, name := range nodeNames {
			items = append(items, map[string]any{
				"metadata": map[string]any{
					"name":              name,
					"creationTimestamp": "2026-05-11T00:00:00Z",
					"labels": map[string]string{
						"fugue.io/role.dns":    "true",
						"fugue.io/schedulable": "true",
					},
				},
				"spec": map[string]any{},
				"status": map[string]any{
					"addresses": []map[string]string{
						{"type": "InternalIP", "address": "10.0.0.10"},
					},
					"conditions": []map[string]string{
						{"type": "Ready", "status": "True", "reason": "KubeletReady", "message": "ready", "lastTransitionTime": "2026-05-11T00:01:00Z"},
						{"type": "DiskPressure", "status": "False", "reason": "KubeletHasNoDiskPressure", "message": "ok", "lastTransitionTime": "2026-05-11T00:01:00Z"},
					},
				},
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
}
