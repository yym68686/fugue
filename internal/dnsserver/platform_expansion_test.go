package dnsserver

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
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

// Use the same two authenticated pools in reverse publication order. A
// removal must use the smaller signed selector, never attach a new proof to
// the larger retained one.
func contractedDNSFixture(t *testing.T) (*dnsServingState, *dnsReleaseBridge, []dnsReadinessFact, time.Time) {
	t.Helper()
	before, after, facts, now := expandedDNSFixture(t)
	old := testkit.Must(buildDNSServingState(before.record, after.payload, "route", "dns-a", "edge-group-a", nil, now))(t)
	after.payload = before.payload
	return old, after, facts[:4], now
}

func TestDNSWithdrawalUsesOnlySurvivingSuccessorEndpoints(t *testing.T) {
	old, bridge, facts, now := contractedDNSFixture(t)
	host := old.payload.Plan.Records[0].Hostname
	before, after := mustDNSJSON(t, old.payload), mustDNSJSON(t, bridge.payload)
	hosts := dnsLiveTransitionRecords(old, bridge, now)
	if !hosts[host] {
		t.Fatal("removing a physical target blocked recovery on the surviving set")
	}
	if len(compatibleDNSReleaseProbes(old, bridge)) != 0 {
		t.Fatal("successor proof authorized the original three-target selector")
	}
	query := new(dns.Msg)
	query.SetQuestion(dns.Fqdn(host), dns.TypeA)
	build := func(observed []dnsReadinessFact) *dnsServingState {
		return testkit.Must(buildDNSServingState(dnsServingCheckpoint{AppliedAt: old.record.AppliedAt, Candidate: bridge.candidate}, bridge.payload, "route", "dns-a", "edge-group-a", observed, now))(t)
	}
	old.transition = newDNSRecordTransition(old, build(facts), hosts)
	got := old.answer(query, "", now)
	if len(got.Answer) != 1 || got.Answer[0].(*dns.A).A.String() != "8.8.8.8" {
		t.Fatal("expected the surviving successor primary", got)
	}
	receipt := captureDecision(t, old, query, "", now)
	if replay, err := ReplayDNSDecision(receipt); err != nil || !replay.Matched || receipt.AnswerPublication == nil || receipt.AnswerPublication.ArtifactID != bridge.candidate.Artifact.ID {
		t.Fatal("missing exact successor provenance", replay, err)
	}
	if got := old.answer(query, "", now.Add(time.Minute)); got.Rcode != dns.RcodeServerFailure {
		t.Fatal("expired authority answered a query", got)
	}
	facts[0].Ready = false
	old.transition = newDNSRecordTransition(old, build(facts), hosts)
	if got := old.answer(query, "", now); got.Rcode != dns.RcodeServerFailure {
		t.Fatal("withdrawal reduced the signed quorum", got)
	}
	if !reflect.DeepEqual(before, mustDNSJSON(t, old.payload)) || !reflect.DeepEqual(after, mustDNSJSON(t, bridge.payload)) {
		t.Fatal("withdrawal changed the signed artifacts")
	}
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

func TestDNSPoolChangePreservesUnchangedIntent(t *testing.T) {
	old, bridge, _, _ := contractedDNSFixture(t)
	host := old.payload.Plan.Records[0].Hostname
	// The declared addresses can include more than the currently
	// eligible pool. A change in eligibility alone leaves them intact.
	bridge.payload.Records = slices.Clone(old.payload.Records)
	for _, direction := range []string{"withdrawal", "addition"} {
		if !dnsTransitionRecords(old, bridge)[host] {
			t.Fatal(direction, "blocked an identical declaration with a changed physical pool")
		}
		if len(compatibleDNSReleaseProbes(old, bridge)) != 0 {
			t.Fatal(direction, "allowed the original selector to reuse a successor proof")
		}
		old.payload, bridge.payload = bridge.payload, old.payload
	}
	bridge.payload.Records[0].Values = []string{"192.0.2.31"}
	if dnsTransitionRecords(old, bridge)[host] {
		t.Fatal("a change unrelated to eligibility passed the intent comparison")
	}
}

func TestDNSPoolChangeDoesNotRelaxRecordAuthority(t *testing.T) {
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
				t.Fatal("pool expansion bypassed the record check")
			}
			old.payload, bridge.payload = bridge.payload, old.payload
			if dnsTransitionRecords(old, bridge)[host] {
				t.Fatal("pool withdrawal bypassed the record check")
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

func TestDNSExpansionRechecksOnlyTheLaggingSharedEdge(t *testing.T) {
	for _, outcome := range []string{"advanced", "still serving previous", "wrong release", "transport failure", "older successor observation", "advanced in reverse order"} {
		t.Run(outcome, func(t *testing.T) {
			old, bridge, observed, _ := expandedDNSFixture(t)
			now := time.Now().UTC()
			host := old.payload.Plan.Records[0].Hostname
			hosts := dnsLiveTransitionRecords(old, bridge, now)
			if !hosts[host] {
				t.Fatal("fixture must permit a per-record transition")
			}
			bridge.routeID = old.routeID
			previous := &model.TrafficReleaseBinding{ReleaseID: old.record.Candidate.Release.ID, RouteArtifactID: old.routeID}
			successor := &model.TrafficReleaseBinding{ReleaseID: bridge.candidate.Release.ID, RouteArtifactID: bridge.routeID}
			lagging := "edge-b"
			if outcome == "advanced in reverse order" {
				lagging = "edge-a"
			}
			previous.ScopeKey = old.record.Candidate.Assignment.ScopeKey
			successor.ScopeKey = bridge.candidate.Assignment.ScopeKey
			// Each shared edge has two required paths. One edge has already
			// changed publication. The newly added edge cannot fill either quorum.
			for i := range observed {
				f := &observed[i]
				f.Proof.TrafficRelease = successor
				f.ObservationID = "later"
				if f.Proof.EdgeID == lagging {
					f.Proof.TrafficRelease = previous
					f.ObservationID = "earlier"
					f.Proof.CheckedAt = f.Proof.CheckedAt.Add(-10 * time.Second)
					f.Proof.ValidUntil = f.Proof.ValidUntil.Add(-10 * time.Second)
				}
			}
			before := mustDNSJSON(t, observed)
			var polls atomic.Int32
			probe := func(ctx context.Context, name, path, address, state string, limit time.Duration) (routeprobe.Proof, error) {
				polls.Add(1)
				deadline, ok := ctx.Deadline()
				if !ok || deadline.After(now.Add(31*time.Second)) {
					t.Error("probe escaped the existing sweep deadline")
				}
				for i, req := range old.payload.Plan.Probes {
					if name != req.Hostname || address != req.Address || path != req.Path {
						continue
					}
					if req.EdgeID != lagging {
						t.Errorf("unexpected repeat probe of %s", req.EdgeID)
					}
					result := observed[i].Proof
					result.CheckedAt = time.Now().UTC()
					switch outcome {
					case "advanced", "advanced in reverse order":
						result.TrafficRelease = successor
					case "older successor observation":
						result.TrafficRelease = successor
						result.CheckedAt = now
					case "wrong release":
						result.TrafficRelease = &model.TrafficReleaseBinding{ReleaseID: "unrelated"}
					case "transport failure":
						return routeprobe.Proof{}, routeprobe.ErrUnavailable
					}
					return result, nil
				}
				t.Error("unplanned endpoint")
				return routeprobe.Proof{}, routeprobe.ErrUnavailable
			}
			service := NewService(config.DNSConfig{DNSNodeID: "dns-a", EdgeGroupID: "edge-group-a", CachePath: filepath.Join(t.TempDir(), "dns")}, nil)
			onCandidate := slices.Clone(observed)
			for i, f := range onCandidate {
				if !dnsFactMatchesRelease(f, bridge.parent, bridge.candidate, bridge.routeID, bridge.payload) {
					onCandidate[i].Ready = false
					onCandidate[i].Reason = "traffic_release_mismatch"
				}
			}
			pending := testkit.Must(buildDNSServingState(dnsServingCheckpoint{Candidate: bridge.candidate, AppliedAt: old.record.AppliedAt}, bridge.payload, bridge.routeID, "dns-a", "edge-group-a", onCandidate, now))(t)
			bridge.splitExpansionPaths = dnsSplitExpansionPaths(old, bridge, hosts, observed, now)
			retained := testkit.Must(service.refreshedDNSServingFacts(t.Context(), old, probe, "candidate_rejected", bridge, observed))(t)
			if polls.Load() != 2 {
				t.Fatalf("expected one check per lagging path, got %d", polls.Load())
			}
			if !bytes.Equal(before, mustDNSJSON(t, observed)) || retained.record.AppliedAt != old.record.AppliedAt {
				t.Fatal("rewrote an observation or extended the retained lease")
			}
			at := time.Now().UTC()
			facts, changed := dnsSupplementTransitionFacts(pending, retained, at, nil)
			advanced := outcome == "advanced" || outcome == "advanced in reverse order"
			if changed != advanced {
				t.Fatalf("unexpected supplementation for %s", outcome)
			}
			fresh := testkit.Must(buildDNSServingState(pending.record, bridge.payload, bridge.routeID, "dns-a", "edge-group-a", facts, at))(t)
			retained.transition = newDNSRecordTransition(retained, fresh, hosts)
			q := new(dns.Msg)
			q.SetQuestion(dns.Fqdn(host), dns.TypeA)
			got := retained.answer(q, "", at)
			if !advanced {
				if got.Rcode != dns.RcodeServerFailure || len(got.Answer) != 0 {
					t.Fatal("mixed different proof sources or admitted the new address", got)
				}
				return
			}
			if got.Rcode != dns.RcodeSuccess || len(got.Answer) != 1 || got.Answer[0].(*dns.A).A.String() != "9.9.9.9" {
				t.Fatal("did not serve a proven shared endpoint", got)
			}
			receipt := captureDecision(t, retained, q, "", at)
			replay, err := ReplayDNSDecision(receipt)
			if err != nil || !replay.Matched || receipt.AnswerPublication == nil || receipt.AnswerPublication.ArtifactID != bridge.candidate.Artifact.ID {
				t.Fatal("transition provenance lost", err)
			}
		})
	}
}

func TestDNSExpansionKeepsRegularSweepOutsideAnExactSplit(t *testing.T) {
	for _, scenario := range []string{"sufficient predecessor", "sufficient successor", "lower quorum", "unauthorized record", "duplicate path", "failed path", "expired path", "foreign publication", "nonpositive checkpoint", "different authority", "unrelated alias", "unbound path", "missing path"} {
		t.Run(scenario, func(t *testing.T) {
			old, bridge, observed, _ := expandedDNSFixture(t)
			bridge.routeID = old.routeID
			now := time.Now().UTC()
			for i := range observed {
				f := &observed[i]
				release := bridge.candidate.Release.ID
				if f.Proof.EdgeID == "edge-b" {
					release = old.record.Candidate.Release.ID
				}
				f.Proof.TrafficRelease = &model.TrafficReleaseBinding{ReleaseID: release, RouteArtifactID: old.routeID, ScopeKey: old.record.Candidate.Assignment.ScopeKey}
			}
			switch scenario {
			case "sufficient predecessor":
				for i := range observed[:4] {
					observed[i].Proof.TrafficRelease.ReleaseID = old.record.Candidate.Release.ID
				}
			case "sufficient successor":
				for i := range observed[:4] {
					observed[i].Proof.TrafficRelease.ReleaseID = bridge.candidate.Release.ID
				}
			case "lower quorum":
				old.payload.Plan.Records[0].MinimumHealthyEdges = 1
				bridge.payload.Plan.Records[0].MinimumHealthyEdges = 1
			case "unauthorized record":
				bridge.payload.Records[0].TenantID = "another-tenant"
			case "duplicate path":
				observed = append(observed, observed[0])
			case "failed path":
				observed[0].Ready = false
				observed[0].Reason = "route_state_mismatch"
			case "expired path":
				observed[0].Proof.ValidUntil = now
			case "foreign publication":
				observed[0].Proof.TrafficRelease.ReleaseID = "unrelated"
			case "nonpositive checkpoint":
				old.record.Positive = false
			case "different authority":
				bridge.payload.Policy.PublicationRole = platformconfig.PublicationRoleCellDNS
			case "unrelated alias":
				alias := old.payload.Plan.Records[0]
				alias.Hostname = "alias.example.test"
				old.payload.Plan.Records = append(old.payload.Plan.Records, alias)
			case "unbound path":
				observed[0].Proof.TrafficRelease = nil
			case "missing path":
				observed = observed[1:]
			}
			before := mustDNSJSON(t, observed)
			hosts := dnsLiveTransitionRecords(old, bridge, now)
			split := dnsSplitExpansionPaths(old, bridge, hosts, observed, now)
			if len(split) != 0 || !bytes.Equal(before, mustDNSJSON(t, observed)) {
				t.Fatal("regular retained probe schedule was altered")
			}
		})
	}
}
