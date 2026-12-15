package api

import (
	"context"
	"encoding/json"
	"fugue/internal/api/internal/dynamicquality"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"slices"
	"testing"
	"time"
)

func TestDynamicQualityPreservesVerifiedMembershipWhenEvidenceExpires(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		previous   []string
		candidates []string
		want       []string
	}{
		{"admitted fallback", []string{"edge-b", "edge-new", "edge-a"}, []string{"edge-a", "edge-new", "edge-b"}, []string{"edge-b", "edge-new", "edge-a"}},
		{"admitted primary", []string{"edge-new", "edge-b", "edge-a"}, []string{"edge-a", "edge-new", "edge-b"}, []string{"edge-new", "edge-b", "edge-a"}},
		{"removed by current constraints", []string{"edge-b", "edge-new", "edge-a"}, []string{"edge-a", "edge-b"}, []string{"edge-b", "edge-a"}},
		{"new unmeasured candidate", []string{"edge-b", "edge-a"}, []string{"edge-a", "edge-new", "edge-b"}, []string{"edge-b", "edge-a"}},
		{"removed primary", []string{"edge-b", "edge-new", "edge-a"}, []string{"edge-new", "edge-a"}, []string{"edge-new", "edge-a"}},
		{"no authorized endpoint", []string{"edge-b", "edge-new", "edge-a"}, nil, nil},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			candidates := []platformconfig.DNSSelectionCandidate{}
			for _, edgeID := range scenario.candidates {
				candidates = append(candidates, platformconfig.DNSSelectionCandidate{EdgeID: edgeID})
			}
			order := preservedDynamicQualityOrder(scenario.previous, []string{"edge-a", "edge-b"}, candidates)
			testkit.Requiref(t, slices.Equal(order, scenario.want), "verified order changed outside current constraints: got %v, want %v", order, scenario.want)
		})
	}
}

func TestDynamicQualityCoversFutureDomainsAndPreservesStaticPinned(t *testing.T) {
	projection, nodes, policy, now := directQueryFixture()
	policy.ECSEnabled, policy.ExplorationPercent = false, 0
	policy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	quality := edgequality.DefaultNetworkPolicy()
	quality.Version = edgequality.DeliveryNetworkPolicyVersion
	policy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: quality, RefreshQueriesPerCycle: 4, RefreshConcurrency: 2}
	projection.Intent.DNS = append(projection.Intent.DNS, platformconfig.DNSIntent{Hostname: "static.example.test", Type: "A", Values: []string{"8.8.4.4"}, TTL: 300})
	mustNoErr(t, projectDirectDNSQueries(&projection, policy, nodes, now))
	jobs, states, err := dynamicQualityRoutes(projection, policy)
	testkit.Require(t, !(err != nil || len(jobs) != 1 || states["static.example.test"] != "static_constraint" || jobs[0].Route.Hostname != "app.example.test"), jobs, states, err)
	projection.Intent.Routes[0].EdgeGroupMode = model.PlatformRouteEdgeGroupModePinned
	projection.Intent.Routes[0].EdgeGroupID = "edge-group-a"
	jobs, states, err = dynamicQualityRoutes(projection, policy)
	testkit.Require(t, !(err != nil || len(jobs) != 0 || states["app.example.test"] != "pinned_constraint"), jobs, states, err)
}

func TestDynamicQualityAliasesUseDeclaredServiceOwner(t *testing.T) {
	projection, nodes, policy, now := directQueryFixture()
	policy.ECSEnabled, policy.ExplorationPercent = false, 0
	policy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	policy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: edgequality.DefaultDeliveryNetworkPolicy(), RefreshQueriesPerCycle: 8, RefreshConcurrency: 2}
	record := projection.Intent.DNS[0]
	record.Hostname = "alias.example.test"
	record.Type = "FUGUE_ROUTE"
	record.Values = nil
	record.Application = nil
	record.Route = &platformconfig.DNSRouteIntent{DNSApplicationIntent: platformconfig.DNSApplicationIntent{IPv4Policy: "auto", IPv6Policy: "auto", TTLPolicy: "record", FallbackPolicy: "fail_closed"}, Hostnames: []string{"app.example.test"}}
	projection.Intent.DNS = append(projection.Intent.DNS, record)
	mustNoErr(t, projectDirectDNSQueries(&projection, policy, nodes, now))
	jobs, states, err := dynamicQualityRoutes(projection, policy)
	testkit.Require(t, !(err != nil || len(jobs) != 2 || states[record.Hostname] != "learning_queued"), jobs, states, err)
	for _, job := range jobs {
		testkit.Require(t, job.EvidenceHostname == "app.example.test", "alias fabricated a service route for its DNS-only name", job)
	}
	other := projection.Intent.Routes[0]
	other.Hostname = "other.example.test"
	projection.Intent.Routes = append(projection.Intent.Routes, other)
	projection.Intent.DNS[1].Route.Hostnames = append(projection.Intent.DNS[1].Route.Hostnames, other.Hostname)
	jobs, states, err = dynamicQualityRoutes(projection, policy)
	testkit.Require(t, !(err != nil || len(jobs) != 2 || states[record.Hostname] != "learning_queued"), "shared owners were permanently excluded", jobs, states, err)
	for _, job := range jobs {
		testkit.Require(t, !(job.Route.Hostname == record.Hostname && (job.EvidenceHostname != record.Hostname || len(job.EvidenceHostnames) != 2)), "shared alias did not retain every declared service", job)
	}
}

func TestDynamicQualityCapturesEveryDeclaredPathAndClass(t *testing.T) {
	projection, nodes, policy, now := directQueryFixture()
	policy.ECSEnabled, policy.ExplorationPercent = false, 0
	policy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	quality := edgequality.DefaultLastValidPolicy()
	quality.AdvantageMS, quality.AdvantageRatio = 30, 0.10
	policy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Comparison: model.PairedLatencyV2, Mode: "all_dynamic", Policy: quality, RefreshQueriesPerCycle: 8, RefreshConcurrency: 2}
	projection.Intent.Routes[0].UpstreamKind = model.EdgeRouteUpstreamKindKubernetesService
	projection.Intent.Routes[0].UpstreamScope = model.EdgeRouteUpstreamScopeLocalService
	streaming, dynamic := true, false
	projection.Intent.Routes[0].Streaming = &dynamic
	other := projection.Intent.Routes[0]
	other.PathPrefix, other.Streaming = "/stream", &streaming
	projection.Intent.Routes = append(projection.Intent.Routes, other)
	mustNoErr(t, projectDirectDNSQueries(&projection, policy, nodes, now))
	jobs, _, err := dynamicQualityRoutes(projection, policy)
	testkit.Require(t, !(err != nil || len(jobs) != 1 || len(jobs[0].EvidenceServices) != 2), "multi-path owner was skipped", jobs, err)
	testkit.Require(t, !(jobs[0].EvidenceServices[0].PathPrefix != "/" || jobs[0].EvidenceServices[0].TrafficClass != "dynamic_api" || jobs[0].EvidenceServices[1].PathPrefix != "/stream" || jobs[0].EvidenceServices[1].TrafficClass != "streaming"), "service paths or classes were mixed", jobs[0])
	for _, service := range jobs[0].EvidenceServices {
		if service.Latency == nil || service.Latency.Version != model.PairedLatencyV2 || service.Latency.OriginRoundTrips != 2 {
			t.Fatalf("source-only comparison lost the AppService dial cost: %+v", service)
		}
	}
	if projection.qualityComparison != model.PairedLatencyV2 || projection.Policy.DNSQueryPolicy.DynamicQuality.Comparison != "" {
		t.Fatal("source-only strategy escaped into the signed runtime policy")
	}
}

func TestDynamicQualityRequiresAServiceOwner(t *testing.T) {
	var server Server
	_, err := server.captureDynamicQualityEvidence(context.Background(), dynamicQualityJob{}, dnsserver.DNSDecisionReceipt{})
	if err == nil {
		t.Fatalf("ownerless evidence did not fail closed: %v", err)
	}
}

func TestDynamicQualityCoverageRetainsDynamicOwnerWithStaticMetadata(t *testing.T) {
	projection, nodes, policy, now := directQueryFixture()
	policy.ECSEnabled, policy.ExplorationPercent = false, 0
	policy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	policy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: edgequality.DefaultComparableDeliveryPolicy(), RefreshQueriesPerCycle: 8, RefreshConcurrency: 2}
	projection.Intent.DNS = append(projection.Intent.DNS, platformconfig.DNSIntent{Hostname: "app.example.test", Type: "TXT", Values: []string{"verification-token"}, TTL: 300})
	mustNoErr(t, projectDirectDNSQueries(&projection, policy, nodes, now))
	jobs, states, err := dynamicQualityRoutes(projection, policy)
	testkit.Require(t, !(err != nil || len(jobs) != 1 || states["app.example.test"] != "learning_queued"), "static metadata hid dynamic coverage", jobs, states, err)
}

func TestDynamicQualityRetainedEvidenceRequiresPublicationRevalidation(t *testing.T) {
	for _, scenario := range []string{"valid", "tampered receipt", "removed candidate", "changed owner", "expired"} {
		t.Run(scenario, func(t *testing.T) {
			receipt, route := businessPublicationFixture(t)
			route.BusinessExploration = nil
			route.PathPrefix = ""
			captured := receipt.Snapshot.CapturedAt
			selection, err := compileBoundPhysicalQualitySelection(receipt, captured)
			mustNoErr(t, err)
			raw, err := json.Marshal(receipt)
			mustNoErr(t, err)
			projection, policy, _, _ := physicalQueryProjectionFixture(t)
			policy.PhysicalRoutes = []platformconfig.PhysicalQualityRoute{route}
			policy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: route.Policy, RefreshQueriesPerCycle: 4, RefreshConcurrency: 2}
			key := "dns-a\x00" + route.Hostname
			var state dynamicquality.State
			state.Finished(key, dynamicQualityEntry{ContextDigest: "same", Compiled: compiledPhysicalDNSSelection{Selection: selection, Evidence: raw}}, route.Policy, captured)
			now := captured.Add(time.Second)
			state.Finished(key, dynamicQualityEntry{Attempted: now, ContextDigest: "same", Failure: "probe timeout"}, route.Policy, now)
			compiled, _, reason := state.UsableSelection(key, "same", nil, route.Policy, now)
			testkit.Require(t, compiled.Selection != nil, "refresh failure discarded the valid selection", reason)
			switch scenario {
			case "tampered receipt":
				receipt.Snapshot.Hostname = "foreign.example.test"
				compiled.Evidence, _ = json.Marshal(receipt)
			case "removed candidate":
				projection.RuntimeSnapshot.DNSSelections[0].Candidates = nil
			case "changed owner":
				projection.Intent.Routes[0].PathPrefix = "/different"
			case "expired":
				now = captured.Add(time.Duration(route.Policy.EvidenceMaxAgeSeconds+1) * time.Second)
			}
			before, _ := json.Marshal(projection)
			err = applyPhysicalDNSSelections(&projection, policy, map[string]compiledPhysicalDNSSelection{key: compiled}, now)
			if scenario == "valid" {
				mustNoErr(t, err)
				testkit.Require(t, !(projection.Policy.DNSAnswerRules[0].SelectionMode != model.DNSAnswerPolicyKindPhysicalQuality || !projection.RuntimeSnapshot.DNSSelections[0].PhysicalSelection.CapturedAt.Equal(captured)), "retained evidence changed policy mode or freshness")
				return
			}
			testkit.Require(t, err != nil, "cached selection bypassed publication validation")
			after, _ := json.Marshal(projection)
			testkit.Require(t, string(before) == string(after), "rejected cache entry partially changed the projection")
		})
	}
}
