package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/dnsserver"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestDNSAnswerExplanationReadsReceiptsWithoutRankingAndToleratesAuditFailure(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		testkit.Check(t, !(request.Method != http.MethodGet || request.URL.Query().Get("hostname") != "alias.example.test" || request.URL.Query().Get("limit") != "1"), "invalid receipt query", request.URL)
		switch request.URL.Path {
		case "/v1/admin/platform-state/dns-decisions/dns-a":
			json.NewEncoder(writer).Encode(map[string]any{"snapshot": dnsserver.DNSDecisionSnapshot{NodeID: "dns-a", Receipts: []dnsserver.DNSDecisionReceipt{{DecisionID: "recorded"}}}})
		case "/v1/admin/platform-state/dns-decisions/dns-b":
			http.Error(writer, "audit unavailable", http.StatusServiceUnavailable)
		default:
			t.Error("retired ranking endpoint queried", request.URL.Path)
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "test-token")
	mustNoErr(t, err)
	client.readRetryCount = 0
	report := dnsAnswerCheckReport{Hostname: "app.example.test", QueryName: "alias.example.test", Pass: true, Nodes: []dnsAnswerCheckNode{{DNSNodeID: "dns-a"}, {DNSNodeID: "dns-a"}, {DNSNodeID: "dns-b"}}}
	addDNSDecisionExplanation(client, &report)
	testkit.Require(t, !(requests != 2 || !report.Pass || len(report.ExplanationErrors) != 1 || len(report.DNSDecisions) != 1 || report.DNSDecisions[0].Receipts[0].DecisionID != "recorded"), "audit failure changed business check or lost evidence", report)
}

func TestDNSAnswerExplanationUsesExplicitPhysicalOwnerForHostedZones(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		testkit.Check(t, !(request.URL.Path != "/v1/admin/platform-state/dns-decisions/physical-a" || request.URL.Query().Get("hostname") != "app.example.test"), "zone inventory ID was mistaken for process owner", request.URL)
		json.NewEncoder(writer).Encode(map[string]any{"snapshot": dnsserver.DNSDecisionSnapshot{NodeID: "physical-a", Receipts: []dnsserver.DNSDecisionReceipt{}}})
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "test-token")
	mustNoErr(t, err)
	report := dnsAnswerCheckReport{Hostname: "app.example.test", Nodes: []dnsAnswerCheckNode{
		{DNSNodeID: "zone-inventory-a", PhysicalNodeID: "physical-a"},
		{DNSNodeID: "zone-inventory-b", PhysicalNodeID: "physical-a"},
	}}
	addDNSDecisionExplanation(client, &report)
	testkit.Require(t, !(requests != 1 || len(report.DNSDecisions) != 1 || len(report.ExplanationErrors) != 0), "physical owner was lost or the same process was queried repeatedly", report)
}

func TestDNSAnswerEdgeReadyAllowsDNSTargetInventoryCheck(t *testing.T) {
	t.Parallel()

	testkit.Require(t, dnsAnswerEdgeReady([]string{"edge-group-country-us"}, nil, true), "expected DNS target answers mapped to an edge group to pass inventory readiness")
	testkit.Require(t, !dnsAnswerEdgeReady(nil, nil, true), "expected DNS target answers without edge group inventory to fail")
}

func TestDNSAnswerEdgeReadyRequiresRouteReadyForHTTPRoutes(t *testing.T) {
	t.Parallel()

	routeReady := map[string]bool{"edge-group-country-de": true}
	testkit.Require(t, dnsAnswerEdgeReady([]string{"edge-group-country-us", "edge-group-country-de"}, routeReady, false), "expected HTTP route answer to pass when one answer edge group is route-ready")
	testkit.Require(t, !dnsAnswerEdgeReady([]string{"edge-group-country-us"}, routeReady, false), "expected HTTP route answer to fail when no answer edge group is route-ready")
}

func TestRouteReadyEdgeGroupsExpandsUnpinnedHealthyGroups(t *testing.T) {
	t.Parallel()

	got := routeReadyEdgeGroups(model.RouteExplainResponse{
		Route: &model.EdgeRouteBinding{
			Status:      model.EdgeRouteStatusActive,
			RoutePolicy: model.EdgeRoutePolicyEnabled,
			UpstreamURL: "http://fugue-fugue.fugue-system.svc.cluster.local:80",
		},
		HealthyEdgeGroups: map[string]bool{
			"edge-group-country-de": true,
			"edge-group-country-us": true,
		},
	})
	testkit.Requiref(t, !(!got["edge-group-country-de"] || !got["edge-group-country-us"] || len(got) != 2), "expected unpinned route to expand to both healthy groups, got %+v", got)
}

func TestDNSAnswerCheckQueryHostnameUsesFugueZoneCNAMECandidate(t *testing.T) {
	t.Parallel()

	nodes := []model.DNSNode{{Zone: "fugue.pro"}}
	got := dnsAnswerCheckQueryHostnameFromCandidates("api.example.com", nodes, []string{
		"api.example.com",
		"d-shared.dns.fugue.pro.",
	})
	testkit.Requiref(t, got == "d-shared.dns.fugue.pro", "expected Fugue DNS target query name, got %q", got)
}

func TestDNSAnswerCheckQueryHostnameKeepsServedHostname(t *testing.T) {
	t.Parallel()

	nodes := []model.DNSNode{{Zone: "fugue.pro"}}
	got := dnsAnswerCheckQueryHostnameFromCandidates("d-shared.dns.fugue.pro", nodes, []string{
		"other.example.com",
	})
	testkit.Requiref(t, got == "d-shared.dns.fugue.pro", "expected original served hostname, got %q", got)
}

func TestUniqueStringsPreserveOrder(t *testing.T) {
	t.Parallel()

	got := uniqueStringsPreserveOrder([]string{"51.38.126.103", "15.204.94.71", "51.38.126.103", "", "15.204.94.71"})
	want := []string{"51.38.126.103", "15.204.94.71"}
	testkit.Requiref(t, len(got) == len(want), "expected %d values, got %+v", len(want), got)
	for index := range want {
		testkit.Requiref(t, got[index] == want[index], "expected order %+v, got %+v", want, got)
	}
}

func TestSummarizeAuthoritativeAnswerSetsReportsUSDEAnswerSplit(t *testing.T) {
	t.Parallel()

	consistent, sets, reasons := summarizeAuthoritativeAnswerSets([]dnsAnswerCheckNode{
		{DNSNodeID: "dns-us", EdgeGroupID: "edge-group-country-us", QueryOK: true, Answers: []string{}},
		{DNSNodeID: "dns-de", EdgeGroupID: "edge-group-country-de", QueryOK: true, Answers: []string{"15.204.94.71"}},
	})
	testkit.Require(t, !consistent, "expected divergent US/DE answers to fail authoritative consistency")
	testkit.Requiref(t, len(sets) == 2, "expected two authoritative answer sets, got %+v", sets)
	joined := strings.Join(reasons, " | ")
	for _, want := range []string{"authoritative answer split", "edge-group-country-us", "edge-group-country-de", "<empty>", "15.204.94.71"} {
		testkit.Requiref(t, strings.Contains(joined, want), "expected split reason to contain %q, got %q", want, joined)
	}
}

func TestSummarizeAuthoritativeAnswerSetsIgnoresAnswerOrder(t *testing.T) {
	t.Parallel()

	consistent, sets, reasons := summarizeAuthoritativeAnswerSets([]dnsAnswerCheckNode{
		{DNSNodeID: "dns-us", EdgeGroupID: "edge-group-country-us", QueryOK: true, Answers: []string{"2001:db8::1", "15.204.94.71"}},
		{DNSNodeID: "dns-de", EdgeGroupID: "edge-group-country-de", QueryOK: true, Answers: []string{"15.204.94.71", "2001:db8::1"}},
	})
	testkit.Requiref(t, consistent, "expected identical answer sets to be consistent, reasons=%v", reasons)
	testkit.Requiref(t, !(len(sets) != 1 || len(sets[0].DNSNodeIDs) != 2), "expected one answer set shared by two nodes, got %+v", sets)
}

func TestSummarizeAuthoritativeAnswerSetsFailsClosedOnQueryFailure(t *testing.T) {
	t.Parallel()

	consistent, _, reasons := summarizeAuthoritativeAnswerSets([]dnsAnswerCheckNode{
		{DNSNodeID: "dns-us", EdgeGroupID: "edge-group-country-us", QueryOK: false},
		{DNSNodeID: "dns-de", EdgeGroupID: "edge-group-country-de", QueryOK: true, Answers: []string{"15.204.94.71"}},
	})
	testkit.Require(t, !consistent, "expected a failed authoritative query to fail consistency")
	if joined := strings.Join(reasons, " | "); !strings.Contains(joined, "authoritative query failed on nodes: dns-us") {
		t.Fatalf("expected failed node evidence, got %q", joined)
	}
}

func TestProbeDNSAnswerHostRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	probe := probeDNSAnswerHost(t.Context(), "app.example.com", "not-an-ip")
	testkit.Requiref(t, !(probe.Pass || probe.Message == ""), "expected invalid candidate IP to fail with evidence, got %+v", probe)
}
