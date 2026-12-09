package dnsserver

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

func TestDNSQueryDistinguishesRecoveringCandidatesFromInvalidOriginalAuthorization(t *testing.T) {
	view, plan, policy, facts, now := queryExecutionFixture()
	view.Records[0].AnswerPolicy.Availability = &model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"edge-a", "edge-b"}, RecoverySuccesses: 3, RecoveryMinSeconds: 60}
	// Fresh positive proofs without the declared sustained recovery history do
	// not authorize an answer or a positive execution receipt.
	records, err := materializeDNSQueries(view, &plan, &policy, facts, now)
	testkit.Require(t, !(err != nil || len(records[0].Candidates) != 0), "recovering candidates were accepted or mistaken for malformed source", err)
	answers, err := executeDNSQueryRecord(records[0], dnsGeoHint{}, now)
	testkit.Require(t, !(len(answers) != 0 || err == nil || !strings.Contains(err.Error(), "no eligible availability candidate")), "recovering execution did not remain a correctly classified rejection", err)
	view.Records[0].Candidates = nil
	view.Records[0].Values = nil
	if _, err := materializeDNSQueries(view, &plan, &policy, facts, now); err == nil || !strings.Contains(err.Error(), "invalid DNS availability authorization") {
		t.Fatal("invalid original authorization was accepted as a runtime state", err)
	}
}

func queryExecutionFixture() (platformconfig.DNSQueryView, platformconfig.DNSReadinessPlan, platformconfig.DNSReadinessPolicy, []dnsReadinessFact, time.Time) {
	plan, policy := readinessTestPlan()
	now := time.Now().UTC()
	facts := []dnsReadinessFact{}
	for _, p := range plan.Probes {
		facts = append(facts, dnsReadinessFact{ProbeID: p.ID, Ready: true, Proof: routeprobe.Proof{Digest: p.RouteDigest, Version: "serving", EdgeID: p.EdgeID, GroupID: p.EdgeGroupID, CheckedAt: now.Add(-time.Second), ValidUntil: now.Add(30 * time.Second)}})
	}
	record := model.EdgeDNSRecord{Name: plan.Records[0].Hostname, Type: "A", Values: []string{"8.8.8.8", "9.9.9.9"}, TTL: 60, AnswerPolicy: model.DNSAnswerPolicy{PolicyKind: model.DNSAnswerPolicyKindPhysicalOrder, PhysicalOrder: &model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}, HealthRequired: true, RouteReadyRequired: true}, Candidates: []model.EdgeDNSAnswerCandidate{
		{IP: "8.8.8.8", EdgeID: "edge-a", EdgeGroupID: "edge-group-a", Country: "aa", Weight: 100},
		{IP: "9.9.9.9", EdgeID: "edge-b", EdgeGroupID: "edge-group-b", Country: "bb", Weight: 100},
	}}
	return platformconfig.DNSQueryView{NodeID: "dns-a", EdgeGroupID: "edge-group-a", Zone: "example.test", Records: []model.EdgeDNSRecord{record, {Name: "_acme-challenge.example.test", Type: "TXT", Values: []string{"expired"}, TTL: 60, ValueExpirations: map[string]time.Time{"expired": now.Add(-time.Second)}}}}, plan, policy, facts, now
}

func TestDNSQueryExecutionRequiresFreshAllPathFactsAndPreservesStaticExpiry(t *testing.T) {
	view, plan, policy, facts, now := queryExecutionFixture()
	before, _ := json.Marshal(view)
	records, err := materializeDNSQueries(view, &plan, &policy, facts, now)
	mustNoErr(t, err)
	testkit.Require(t, !(records[0].TTL != 30 || len(records[0].Candidates) != 2 || len(records[1].Values) != 0), "fresh lease bound or ACME expiry lost")
	answers, err := executeDNSQueryRecord(records[0], dnsGeoHint{Country: "bb", Source: "ecs"}, now)
	testkit.Require(t, !(err != nil || len(answers) != 1 || answers[0].(*dns.A).A.String() != "8.8.8.8"), "client geography overrode declared physical order", err)
	records[0].AnswerPolicy.ECSEnabled = false
	answers, err = executeDNSQueryRecord(records[0], dnsGeoHint{Country: "bb", Source: "ecs"}, now)
	testkit.Require(t, !(err != nil || answers[0].(*dns.A).A.String() != "8.8.8.8"), "disabled ECS affected selection", err)
	shortQuorum := append([]dnsReadinessFact(nil), facts...)
	shortQuorum[2].Proof.ValidUntil = now.Add(5 * time.Second)
	bounded, err := materializeDNSQueries(view, &plan, &policy, shortQuorum, now)
	testkit.Require(t, !(err != nil || bounded[0].TTL != 5), "answer TTL outlives required peer proof", err)
	partial := append([]dnsReadinessFact(nil), facts...)
	partial[0].Ready = false
	records, err = materializeDNSQueries(view, &plan, &policy, partial, now)
	testkit.Require(t, !(err != nil || len(records[0].Values) != 0), "one failed dependency satisfied quorum", err)
	records, err = materializeDNSQueries(view, &plan, &policy, facts, now.Add(time.Minute))
	testkit.Require(t, !(err != nil || len(records[0].Values) != 0), "expired facts renewed by query", err)
	after, _ := json.Marshal(view)
	testkit.Require(t, string(before) == string(after), "query mutated signed authorization")
}

func TestDNSQueryReceiptBindsExactReleaseAndConsumer(t *testing.T) {
	view, plan, policy, facts, now := queryExecutionFixture()
	service := &Service{Config: config.DNSConfig{DNSNodeID: view.NodeID, EdgeGroupID: view.EdgeGroupID}}
	candidate := dnsPlatformCandidate{Artifact: model.PlatformArtifact{ID: "artifact", ContentHash: "digest", Content: map[string]any{"query_views": []platformconfig.DNSQueryView{view}, "readiness_plan": plan, "policy": platformconfig.PolicySnapshot{DNSReadiness: &policy}}}}
	assignment := model.PlatformConsumerAssignment{ReleaseSetID: "release", ExpectedConsumerSetID: "expected", FencingToken: 7}
	factsReceipt := dnsReadinessReceipt{ArtifactID: "artifact", ArtifactDigest: "digest", ReleaseSetID: "release", ExpectedConsumerSetID: "expected", FencingToken: 7, NodeID: view.NodeID, Facts: facts, Status: DNSReadinessStatus{CheckedAt: now}}
	receipt, err := service.evaluatePlatformDNSQueries(candidate, assignment, &factsReceipt)
	testkit.Requiref(t, !(err != nil || receipt.Status.Serving || receipt.Status.Questions < 2 || receipt.Status.Answers < 1 || receipt.Status.ViewDigest == "" || len(receipt.Zones) != 1 || len(receipt.Zones[0].Records[1].Values) != 0), "invalid query receipt: %+v %v", receipt, err)
	for name, mutate := range map[string]func(*dnsReadinessReceipt){
		"artifact": func(r *dnsReadinessReceipt) { r.ArtifactID = "other" },
		"digest":   func(r *dnsReadinessReceipt) { r.ArtifactDigest = "other" },
		"release":  func(r *dnsReadinessReceipt) { r.ReleaseSetID = "other" },
		"expected": func(r *dnsReadinessReceipt) { r.ExpectedConsumerSetID = "other" },
		"fence":    func(r *dnsReadinessReceipt) { r.FencingToken++ },
		"node":     func(r *dnsReadinessReceipt) { r.NodeID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := factsReceipt
			mutate(&bad)
			if _, err := service.evaluatePlatformDNSQueries(candidate, assignment, &bad); err == nil {
				t.Fatal("unbound facts admitted to query")
			}
		})
	}
}

func TestDNSQueryMaterializationPreservesPartialTXTExpiryAcrossRepeatedReads(t *testing.T) {
	view, plan, policy, facts, now := queryExecutionFixture()
	view.Records[1].Values = []string{"expired", "surviving"}
	view.Records[1].ValueExpirations["surviving"] = now.Add(20 * time.Second)
	records, err := materializeDNSQueries(view, &plan, &policy, facts, now)
	mustNoErr(t, err)
	answers, err := executeDNSQueryRecord(records[1], dnsGeoHint{}, now.Add(time.Second))
	testkit.Requiref(t, !(err != nil || len(answers) != 1 || answers[0].(*dns.TXT).Txt[0] != "surviving" || answers[0].Header().Ttl != 19), "partial expiry lost live TXT value: %v %v", answers, err)
	if _, exists := records[1].ValueExpirations["expired"]; exists {
		t.Fatal("expired value retained stale lease reference")
	}
}

func TestDNSQueryShadowReportsBoundedReadinessFailuresWithoutServing(t *testing.T) {
	view, plan, policy, facts, _ := queryExecutionFixture()
	s := &Service{Config: config.DNSConfig{DNSNodeID: view.NodeID, EdgeGroupID: view.EdgeGroupID}}
	p := platformconfig.PolicySnapshot{MaxStaleSeconds: 3600, DNSReadiness: &policy,
		DNSAuthorities:    []platformconfig.DNSAuthorityPolicy{{NodeID: view.NodeID, Zone: view.Zone, Nameservers: []string{"ns.example.test"}, TTLSeconds: 60}},
		DNSClientPolicies: []platformconfig.DNSClientPolicy{{NodeID: view.NodeID}},
	}
	c := dnsPlatformCandidate{Artifact: model.PlatformArtifact{ID: "artifact", ContentHash: "digest", Content: map[string]any{"query_views": []platformconfig.DNSQueryView{view}, "readiness_plan": plan, "policy": p}}}
	a := model.PlatformConsumerAssignment{ReleaseSetID: "release", ExpectedConsumerSetID: "expected", FencingToken: 7}
	r := dnsReadinessReceipt{ArtifactID: c.Artifact.ID, ArtifactDigest: c.Artifact.ContentHash, ReleaseSetID: a.ReleaseSetID, ExpectedConsumerSetID: a.ExpectedConsumerSetID, FencingToken: a.FencingToken, NodeID: view.NodeID, Facts: append([]dnsReadinessFact(nil), facts...)}
	r.Facts[0].Ready, r.Facts[0].Reason = false, "not_observed"
	receipt, err := s.evaluatePlatformDNSQueries(c, a, &r)
	testkit.Requiref(t, !(receipt != nil || err == nil || !strings.Contains(err.Error(), "DNS artifact wire probe failed") || !strings.Contains(err.Error(), "not_observed=1") || !strings.Contains(err.Error(), "ready_records=0/1")), "wire rejection lost readiness diagnostics: %+v %v", receipt, err)
	testkit.Require(t, !(strings.Contains(err.Error(), view.Records[0].Name) || s.platformServing.Load() != nil), "failed shadow exposed record identity or acquired serving state")
	r.Facts = facts
	receipt, err = s.evaluatePlatformDNSQueries(c, a, &r)
	testkit.Requiref(t, !(err != nil || receipt == nil || receipt.Status.Serving || receipt.Status.WireSnapshotProbes == 0 || s.platformServing.Load() != nil), "recovered shadow changed serving behavior: %+v %v", receipt, err)
}
