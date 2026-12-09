package api

import (
	"encoding/json"
	"reflect"
	"testing"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
)

func TestOrderedProjectionPreservesStaticAndOwnedAliasConstraints(t *testing.T) {
	projection, nodes, strategy, now := directQueryFixture()
	strategy.ECSEnabled, strategy.ExplorationPercent = false, 0
	strategy.OrderedProjection = &platformconfig.DNSOrderedProjection{
		DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}},
		Overrides:    []platformconfig.DNSOrderOverride{{NodeID: "dns-a", Hostname: "alias.example.test", Type: "A", Order: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-b", "edge-a"}}}},
	}
	alias := projection.Intent.DNS[0]
	alias.Hostname, alias.RecordKind = "alias.example.test", model.EdgeDNSRecordKindCustomDomainTarget
	static := platformconfig.DNSIntent{Hostname: "static.example.test", Type: "A", Values: []string{"1.1.1.1"}, TTL: 300}
	projection.Intent.DNS = append(projection.Intent.DNS, alias, static)
	before, _ := json.Marshal(projection.Intent)
	mustNoErr(t, projectDirectDNSQueries(&projection, strategy, nodes, now))
	testkit.Require(t, !(len(projection.Policy.DNSAnswerRules) != 2 || projection.Policy.DNSQueryPolicy.OrderedProjection == nil), "explicit configuration or aliases lost")
	for _, rule := range projection.Policy.DNSAnswerRules {
		want := []string{"edge-a", "edge-b"}
		if rule.Hostname == alias.Hostname {
			want = []string{"edge-b", "edge-a"}
		}
		testkit.Require(t, !(rule.SelectionMode != model.DNSAnswerPolicyKindPhysicalOrder || !reflect.DeepEqual(rule.PhysicalOrder.OrderedEdgeIDs, want)), "order not configuration-bound", rule)
	}
	for _, fact := range projection.RuntimeSnapshot.DNSSelections {
		testkit.Require(t, !(fact.PhysicalSelection != nil || len(fact.PhysicalEvidence) != 0 || fact.SelectedEdgeGroupID != "" || len(fact.ScopedCandidates) != 0), "invented measurement or legacy authority")
		for _, candidate := range fact.Candidates {
			testkit.Require(t, !(candidate.Score != 0 || candidate.Weight != 0 || candidate.Country != "" || candidate.Priority != 0), "legacy scoring leaked into inventory")
		}
	}
	after, _ := json.Marshal(projection.Intent)
	testkit.Require(t, string(before) == string(after), "static or route intent changed")
}

func TestPassiveOrderedProjectionAdmitsReadyCandidatesWithoutChangingFixedOrder(t *testing.T) {
	projection, nodes, strategy, now := directQueryFixture()
	strategy.ECSEnabled, strategy.ExplorationPercent = false, 0
	strategy.DynamicQuality = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: edgequality.DefaultDeliveryNetworkPolicy(), RefreshQueriesPerCycle: 4, RefreshConcurrency: 2}
	strategy.OrderedProjection = &platformconfig.DNSOrderedProjection{
		DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a"}},
		Overrides: []platformconfig.DNSOrderOverride{{NodeID: "dns-a", Hostname: "alias.example.test", Type: "A",
			Order: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a"}}}},
	}
	alias := projection.Intent.DNS[0]
	alias.Hostname, alias.RecordKind = "alias.example.test", model.EdgeDNSRecordKindCustomDomainTarget
	seeded := alias
	seeded.Hostname = "seeded.example.test"
	strategy.OrderedProjection.Overrides = append(strategy.OrderedProjection.Overrides, platformconfig.DNSOrderOverride{
		NodeID: "dns-a", Hostname: seeded.Hostname, Type: "A", BootstrapOnly: true,
		Order: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-b"}},
	})
	projection.Intent.DNS = append(projection.Intent.DNS, alias, seeded)
	mustNoErr(t, projectOrderedDNSQueries(&projection, strategy, nodes, now))
	for _, rule := range projection.Policy.DNSAnswerRules {
		want := []string{"edge-a", "edge-b"}
		if rule.Hostname == alias.Hostname {
			want = []string{"edge-a"}
		}
		if rule.Hostname == seeded.Hostname {
			want = []string{"edge-b", "edge-a"}
		}
		testkit.Requiref(t, reflect.DeepEqual(rule.PhysicalOrder.OrderedEdgeIDs, want), "wrong signed candidate set for %s: %+v", rule.Hostname, rule.PhysicalOrder)
	}
	published := projection.Policy.DNSQueryPolicy.OrderedProjection.Overrides
	testkit.Require(t, !(len(published) != 1 || published[0].Hostname != alias.Hostname || len(strategy.OrderedProjection.Overrides) != 2), "bootstrap metadata escaped into serving policy or mutated source policy")
}

func TestOfflineProjectionRemovesCandidateWithoutReorderingAlternatives(t *testing.T) {
	projection, nodes, strategy, now := directQueryFixture()
	strategy.ECSEnabled, strategy.ExplorationPercent = false, 0
	strategy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	input := &platformproducer.ProjectionPolicyInput{DNSReadiness: &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 8, MaxProbes: 4096}, DNSQueryPolicy: &strategy,
		OfflineEdges: []platformproducer.OfflineEdge{{EdgeID: nodes[0].ID, EdgeGroupID: nodes[0].EdgeGroupID, PublicIPv4: nodes[0].PublicIPv4, Reason: "maintenance"}}}
	mustNoErr(t, projectDNSReadinessWithPolicy(&projection, nodes, now, input))
	mustNoErr(t, projectDirectDNSQueries(&projection, strategy, nodes, now))
	for _, rule := range projection.Policy.DNSAnswerRules {
		testkit.Require(t, reflect.DeepEqual(rule.PhysicalOrder.OrderedEdgeIDs, []string{"edge-b"}), "held endpoint still selected or survivor order changed", rule)
	}
	for _, fact := range projection.RuntimeSnapshot.DNSSelections {
		for _, candidate := range fact.Candidates {
			testkit.Require(t, candidate.EdgeID != nodes[0].ID, "held endpoint remained in signed candidate input")
		}
	}
	testkit.Require(t, !(len(projection.Policy.DNSAnswerRules) == 0 || !reflect.DeepEqual(strategy.OrderedProjection.DefaultOrder.OrderedEdgeIDs, []string{"edge-a", "edge-b"})), "offline projection mutated original priority policy")
}

func TestOrderedProjectionStillRequiresExactQualityOptIn(t *testing.T) {
	projection, nodes, strategy, now := directQueryFixture()
	strategy.ECSEnabled, strategy.ExplorationPercent = false, 0
	strategy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	strategy.PhysicalRoutes = []platformconfig.PhysicalQualityRoute{{Hostname: "app.example.test", TrafficClass: "streaming", Policy: edgequality.DefaultNetworkPolicy()}}
	mustNoErr(t, projectDirectDNSQueries(&projection, strategy, nodes, now))
	testkit.Require(t, !(projection.Policy.DNSAnswerRules[0].SelectionMode != model.DNSAnswerPolicyKindPhysicalQuality || projection.Policy.DNSAnswerRules[0].PhysicalOrder != nil || projection.RuntimeSnapshot.DNSSelections[0].PhysicalSelection != nil), "configured order bypassed missing quality evidence")
}

func TestOrderedProjectionRejectsEmptyAuthorizedOrderAtomically(t *testing.T) {
	projection, nodes, strategy, now := directQueryFixture()
	strategy.ECSEnabled, strategy.ExplorationPercent = false, 0
	strategy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-foreign"}}}
	before, _ := json.Marshal(projection)
	if err := projectOrderedDNSQueries(&projection, strategy, nodes, now); err == nil {
		t.Fatal("unknown endpoint authorized")
	}
	after, _ := json.Marshal(projection)
	testkit.Require(t, string(before) == string(after), "failure mutated projection")
}

func TestOrderedProjectionPreservesPinnedRouteConstraint(t *testing.T) {
	projection, nodes, strategy, now := directQueryFixture()
	strategy.ECSEnabled, strategy.ExplorationPercent = false, 0
	strategy.OrderedProjection = &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}}
	projection.Intent.Routes[0].EdgeGroupMode = model.PlatformRouteEdgeGroupModePinned
	projection.Intent.Routes[0].EdgeGroupID = "edge-group-b"
	mustNoErr(t, projectOrderedDNSQueries(&projection, strategy, nodes, now))
	testkit.Require(t, !(!reflect.DeepEqual(projection.Policy.DNSAnswerRules[0].PhysicalOrder.OrderedEdgeIDs, []string{"edge-b"}) || len(projection.RuntimeSnapshot.DNSSelections[0].Candidates) != 1), "configured order overrode pinned constraint")
}
