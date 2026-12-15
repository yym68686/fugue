package dnsserver

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
)

func expandedDNSFixture(t *testing.T) (*dnsServingState, *dnsReleaseBridge, []dnsReadinessFact, time.Time) {
	t.Helper()
	old, bridge, facts, now := narrowedPhysicalTransitionFixture(t, false)
	p := &bridge.payload
	row := &p.Queries[0].Records[0]
	row.Candidates = append(row.Candidates, model.EdgeDNSAnswerCandidate{IP: "1.1.1.1", EdgeID: "edge-c", EdgeGroupID: "edge-group-a", Weight: 100})
	row.Values = append(row.Values, "1.1.1.1")
	sel := row.AnswerPolicy.PhysicalSelection
	sel.PrimaryEdgeID, sel.OrderedEdgeIDs = "edge-c", []string{"edge-c", "edge-b", "edge-a"}
	for _, payload := range []*dnsServingPayload{&old.payload, p} {
		r := payload.Queries[0].Records[0]
		payload.Records = []platformconfig.DNSIntent{{Hostname: r.Name, Type: "A", TenantID: r.TenantID, AppID: r.AppID, RecordKind: "hosted", Values: slices.Clone(r.Values), TTL: r.TTL}}
	}
	target := platformconfig.DNSReadinessTarget{EdgeID: "edge-c", EdgeGroupID: "edge-group-a", Address: "1.1.1.1", Family: "A"}
	for i, req := range p.Plan.Probes[:2] {
		req.EdgeID, req.Address = target.EdgeID, target.Address
		req.ID = testkit.Must(platformconfig.DNSReadinessProbeID(req))(t)
		target.ProbeIDs = append(target.ProbeIDs, req.ID)
		p.Plan.Probes = append(p.Plan.Probes, req)
		f := facts[i]
		f.ProbeID, f.Proof.EdgeID = req.ID, req.EdgeID
		facts = append(facts, f)
	}
	p.Plan.Records[0].Targets = append([]platformconfig.DNSReadinessTarget{target}, p.Plan.Records[0].Targets...)
	return old, bridge, facts, now
}

func TestDNSExpansionUsesOnlyCommonEndpoints(t *testing.T) {
	old, bridge, facts, now := expandedDNSFixture(t)
	host := old.payload.Plan.Records[0].Hostname
	before, after := mustDNSJSON(t, old.payload), mustDNSJSON(t, bridge.payload)
	hosts := dnsTransitionRecords(old, bridge)
	testkit.Require(t, hosts[host], "an additional physical Edge vetoed the original pool")
	testkit.Require(t, len(compatibleDNSReleaseProbes(old, bridge)) == 0, "expanded selector rebound into LKG")
	query := new(dns.Msg)
	query.SetQuestion(dns.Fqdn(host), dns.TypeA)
	build := func(f []dnsReadinessFact) *dnsServingState {
		return testkit.Must(buildDNSServingState(dnsServingCheckpoint{AppliedAt: old.record.AppliedAt, Candidate: bridge.candidate}, bridge.payload, "route", "dns-a", "edge-group-a", f, now))(t)
	}
	next := build(facts)
	if got := next.answer(query, "", now); len(got.Answer) != 1 || got.Answer[0].(*dns.A).A.String() != "1.1.1.1" {
		t.Fatal("new endpoint must lead after full activation", got)
	}
	old.transition = newDNSRecordTransition(old, next, hosts)
	if got := old.answer(query, "", now); len(got.Answer) != 1 || got.Answer[0].(*dns.A).A.String() != "9.9.9.9" {
		t.Fatal("transition must execute successor order on shared endpoints", got)
	}
	receipt := captureDecision(t, old, query, "", now)
	if replay, err := ReplayDNSDecision(receipt); err != nil || !replay.Matched || receipt.AnswerPublication == nil || receipt.AnswerPublication.ArtifactID != bridge.candidate.Artifact.ID {
		t.Fatal("lost successor provenance", replay, err)
	}
	if got := old.answer(query, "", now.Add(time.Minute)); got.Rcode != dns.RcodeServerFailure {
		t.Fatal("expired transition", got)
	}
	facts[0].Ready = false
	old.transition = newDNSRecordTransition(old, build(facts), hosts)
	if got := old.answer(query, "", now); got.Rcode != dns.RcodeServerFailure {
		t.Fatal("new endpoint contributed to old quorum", got)
	}
	testkit.Require(t, reflect.DeepEqual(before, mustDNSJSON(t, old.payload)) && reflect.DeepEqual(after, mustDNSJSON(t, bridge.payload)), "changed signed payloads")
}

func TestDNSExpansionDoesNotRelaxRecordAuthority(t *testing.T) {
	for _, scenario := range []string{"owner", "weight", "replacement", "group", "path", "quorum", "failure domain", "selector", "rule", "availability", "cell", "policy", "scope", "alias", "older"} {
		t.Run(scenario, func(t *testing.T) {
			old, bridge, _, now := expandedDNSFixture(t)
			host := old.payload.Plan.Records[0].Hostname
			p := &bridge.payload
			row := &p.Queries[0].Records[0]
			switch scenario {
			case "owner":
				p.Records[0].TenantID = "other"
			case "weight":
				row.Candidates[0].Weight++
			case "replacement":
				row.Candidates[0].IP = "1.0.0.1"
				p.Plan.Records[0].Targets[1].Address = "1.0.0.1"
			case "group":
				p.Plan.Records[0].Targets[1].EdgeGroupID = "another"
			case "path":
				p.Plan.Probes[0].Path = "/other"
			case "quorum":
				p.Plan.Records[0].MinimumHealthyEdges--
			case "failure domain":
				p.Plan.Records[0].MinDistinctDomains = map[string]int{"host": 2}
			case "selector":
				row.AnswerPolicy.PhysicalSelection.OrderedEdgeIDs = append(row.AnswerPolicy.PhysicalSelection.OrderedEdgeIDs, "outside")
			case "rule":
				p.Policy.DNSAnswerRules[0].SelectionMode = model.DNSAnswerPolicyKindPhysicalOrder
			case "availability":
				row.AnswerPolicy.Availability = &model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"edge-b", "edge-c"}, RecoverySuccesses: 2, RecoveryMinSeconds: 10}
			case "cell":
				old.payload.Policy.PublicationRole = platformconfig.PublicationRoleCellDNS
				p.Policy.PublicationRole = platformconfig.PublicationRoleCellDNS
			case "policy":
				p.Policy.DNSReadiness.FactFreshnessSeconds++
			case "scope":
				row.ScopedCandidates = []model.EdgeDNSScopedAnswerCandidates{{ScopeKey: "region:bb", Candidates: row.Candidates}}
			case "alias":
				p.Records = append(p.Records, platformconfig.DNSIntent{Hostname: host, Type: "CNAME", Values: []string{"next.example.test"}})
			case "older":
				bridge.candidate.Release.ReleasedAt = now.Add(-time.Hour)
			}
			if dnsTransitionRecords(old, bridge)[host] {
				t.Fatal("unexpected transition")
			}
		})
	}
}

func TestDNSExpandedPoolWaitsForExactSuccessorRecovery(t *testing.T) {
	old, bridge, facts, now := expandedDNSFixture(t)
	policy := &model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"edge-a", "edge-b", "edge-c"}, RecoverySuccesses: 3, RecoveryMinSeconds: 60}
	for _, p := range []*dnsServingPayload{&old.payload, &bridge.payload} {
		p.Queries[0].Records[0].AnswerPolicy.Availability = policy
		p.Policy.DNSReadiness.FactFreshnessSeconds = 120
	}
	// A rollout changes both the physical pool and the exact route digest.
	p := bridge.payload.Plan
	for i := range p.Probes {
		req := &p.Probes[i]
		prior := req.ID
		req.RouteDigest = "sha256:" + strings.Repeat("e", 64)
		req.ID = testkit.Must(platformconfig.DNSReadinessProbeID(*req))(t)
		for _, target := range p.Records[0].Targets {
			for j, id := range target.ProbeIDs {
				if id == prior {
					target.ProbeIDs[j] = req.ID
				}
			}
		}
		facts[i].ProbeID, facts[i].Proof.Digest = req.ID, req.RouteDigest
	}
	hosts := dnsTransitionRecords(old, bridge)
	scheduler := &dnsReadinessScheduler{}
	q := new(dns.Msg)
	q.SetQuestion(dns.Fqdn(p.Records[0].Hostname), dns.TypeA)
	for _, offset := range []time.Duration{0, 30 * time.Second, 30 * time.Second, 59 * time.Second, 60 * time.Second} {
		at := now.Add(offset)
		for i := range facts {
			facts[i].Proof.CheckedAt = at
			facts[i].Proof.ValidUntil = at.Add(30 * time.Second)
			scheduler.observeProbeHistory(&facts[i], bridge.payload.Policy.DNSReadiness, at)
		}
		next := testkit.Must(buildDNSServingState(dnsServingCheckpoint{AppliedAt: old.record.AppliedAt, Candidate: bridge.candidate}, bridge.payload, "route", "dns-a", "edge-group-a", facts, at))(t)
		old.transition = newDNSRecordTransition(old, next, hosts)
		got := old.answer(q, "", at)
		if offset < time.Minute {
			if got.Rcode != dns.RcodeServerFailure {
				t.Fatal("bypassed recovery", offset, got)
			}
		} else if len(got.Answer) != 1 || got.Answer[0].(*dns.A).A.String() != "9.9.9.9" {
			t.Fatal("recovered shared endpoint did not resume", got)
		}
	}
}
