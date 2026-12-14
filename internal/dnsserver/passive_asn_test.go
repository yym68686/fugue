package dnsserver

import (
	"fugue/internal/bundleauth"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"github.com/miekg/dns"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"
)

func passiveASNTestRuntime(t *testing.T, mode string, wins bool) (*dnsServingState, *dnsPassiveRuntime, time.Time) {
	t.Helper()
	st, now := decisionTestState(t)
	st.payload.Policy.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{DynamicQuality: &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic"}, OrderedProjection: &platformconfig.DNSOrderedProjection{}}
	st.record.Candidate.Assignment.ReleaseChannel = model.PlatformArtifactReleaseChannelFull
	st.record.Candidate.Assignment.ReleaseSetID = "parent-a"
	st.record.Candidate.Assignment.ExpectedConsumerSetID = "set-a"
	st.record.Candidate.Assignment.FencingToken = 1
	artifact := st.record.Candidate.Artifact
	prefix := netip.MustParsePrefix("203.0.113.0/24")
	p := passiveasn.Publication{Mode: mode, DNSArtifactID: artifact.ID, DNSDigest: artifact.ContentHash, ReleaseSetID: "parent-a", NodeID: "dns-a", ConsumerSetID: "set-a", FencingToken: 1,
		CohortExploration: true,
		ObservedAt:        now.Add(-time.Second), ExpiresAt: now.Add(18 * time.Second), ResolverSourceAt: now.Add(-time.Hour),
		Bindings: []passiveasn.Binding{{Prefix: prefix, ASN: 64496}}, Resolvers: []netip.Prefix{netip.MustParsePrefix("198.51.100.0/24")}}
	if wins {
		p.Pairs = []edgequality.PassiveASNComparison{{ASN: 64496, Family: 4, Left: edgequality.PassiveEndpoint{EdgeID: "edge-a", GroupID: "edge-group-a", Address: "8.8.8.8"}, Right: edgequality.PassiveEndpoint{EdgeID: "edge-b", GroupID: "edge-group-b", Address: "9.9.9.9"}, Preferred: "edge-b", SharedWindows: 3, RightWinWindows: 3, ObservedAt: now.Add(-time.Hour), Prefixes: []netip.Prefix{prefix}}}
	}
	keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
	signed := testkit.Must(passiveasn.Sign(p, keys))(t)
	view := testkit.Must(passiveasn.Verify(signed, model.PlatformConsumerAssignment{ArtifactID: artifact.ID, ContentHash: artifact.ContentHash, ReleaseSetID: "parent-a", ExpectedConsumerSetID: "set-a", FencingToken: 1}, "dns-a", keys, now))(t)
	return st, &dnsPassiveRuntime{view: view, node: "dns-a"}, now
}

func passiveASNTestQuery(subnet string, bits uint8) *dns.Msg {
	req := new(dns.Msg)
	req.SetQuestion("target.example.test.", dns.TypeA)
	if subnet != "" {
		req.SetEdns0(1232, false)
		req.IsEdns0().Option = append(req.IsEdns0().Option, &dns.EDNS0_SUBNET{Code: dns.EDNS0SUBNET, Family: 1, Address: net.ParseIP(subnet), SourceNetmask: bits})
	}
	return req
}

func TestPassiveASNForwardingFailoverAndRecovery(t *testing.T) {
	st, runtime, now := passiveASNTestRuntime(t, "active", true)
	keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
	p := runtime.view.Publication
	primary, backup := p.Pairs[0].Left, p.Pairs[0].Right
	successor, _, _ := passiveASNTestRuntime(t, "active", true)
	successor.record.Candidate.Artifact.ID = "successor"
	st.transition = &dnsRecordTransition{state: successor, hosts: map[string]bool{"target.example.test": true}}
	assignment := st.record.Candidate.Assignment
	assignment.ArtifactID = st.record.Candidate.Artifact.ID
	assignment.ContentHash = st.record.Candidate.Artifact.ContentHash
	for _, tc := range []struct {
		name            string
		holds, failures []edgequality.PassiveEndpoint
		want            string
	}{
		{"missing feedback", []edgequality.PassiveEndpoint{primary}, nil, primary.Address},
		{"failed primary", []edgequality.PassiveEndpoint{primary}, []edgequality.PassiveEndpoint{primary}, backup.Address},
		{"all failed", []edgequality.PassiveEndpoint{primary, backup}, []edgequality.PassiveEndpoint{primary, backup}, ""},
		{"recovered primary", nil, nil, primary.Address},
		{"failed preferred challenger", []edgequality.PassiveEndpoint{backup}, []edgequality.PassiveEndpoint{backup}, primary.Address},
	} {
		now = now.Add(time.Second)
		p.ObservedAt = now
		p.ExplorationHolds, p.ForwardingFailures = tc.holds, tc.failures
		signed := testkit.Must(passiveasn.Sign(p, keys))(t)
		runtime.view = testkit.Must(passiveasn.Verify(signed, assignment, runtime.node, keys, now))(t)
		req := passiveASNTestQuery("", 0)
		if slices.Contains(tc.failures, backup) {
			req = passiveASNTestQuery("203.0.113.0", 24)
		}
		ans := st.answerObserved(req, "198.51.100.2:53", now, nil, runtime)
		if tc.want == "" {
			fallback := successor.answerObserved(req, "198.51.100.2:53", now, nil, runtime)
			if fallback.Rcode != dns.RcodeSuccess || len(fallback.Answer) == 0 {
				t.Fatalf("expected a usable successor to exercise withdrawal: %v", fallback)
			}
			if ans.Rcode != dns.RcodeServerFailure || len(ans.Answer) != 0 {
				t.Fatalf("%s: expected SERVFAIL without addresses, got %v", tc.name, ans)
			}
			continue
		}
		if ans.Rcode != dns.RcodeSuccess || len(ans.Answer) != 1 || ans.Answer[0].(*dns.A).A.String() != tc.want {
			t.Fatalf("%s: expected %s, got %v", tc.name, tc.want, ans)
		}
	}
}

func TestSignedWithdrawalNeedsNewerActiveDecision(t *testing.T) {
	state, runtime, now := passiveASNTestRuntime(t, "active", true)
	binding := state.passiveASNBinding()
	assignment := state.record.Candidate.Assignment
	assignment.ArtifactID, assignment.ContentHash = binding.artifact, binding.digest
	keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
	publication := runtime.view.Publication
	verified := func() *passiveasn.View {
		t.Helper()
		signed := testkit.Must(passiveasn.Sign(publication, keys))(t)
		return testkit.Must(passiveasn.Verify(signed, assignment, runtime.node, keys, now))(t)
	}
	publication.ExplorationHolds = []edgequality.PassiveEndpoint{publication.Pairs[0].Left}
	publication.ForwardingFailures = publication.ExplorationHolds
	previous := verified()
	publication.ForwardingFailures, publication.ExplorationHolds = nil, nil
	if binding.acceptsUpdate(previous, verified()) {
		t.Fatal("same-time decision lifted a denial")
	}
	publication.ObservedAt = now
	publication.Mode = "shadow"
	if binding.acceptsUpdate(previous, verified()) {
		t.Fatal("shadow observation lifted an active denial")
	}
	publication.Mode = "active"
	recovery := verified()
	if !binding.acceptsUpdate(previous, recovery) || binding.acceptsUpdate(recovery, previous) {
		t.Fatal("newer active recovery must supersede a withdrawal and reject its replay")
	}
}

func TestForwardingWithdrawalPrecedesQualityAndSurvivesExpiry(t *testing.T) {
	for _, scenario := range []struct {
		name, mode                   string
		fixed, expired, rebound, all bool
		want                         string
	}{
		{name: "last fraction", mode: "active", want: "9.9.9.9"},
		{name: "fixed", mode: "active", fixed: true, want: "9.9.9.9"},
		{name: "expired", mode: "active", expired: true, want: "9.9.9.9"},
		{name: "expired without alternative", mode: "active", expired: true, all: true},
		{name: "shadow", mode: "shadow", want: "8.8.8.8"},
		{name: "other assignment", mode: "active", rebound: true, want: "8.8.8.8"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			state, runtime, now := passiveASNTestRuntime(t, scenario.mode, true)
			publication := runtime.view.Publication
			publication.ObservedAt = now.Add(-2 * time.Second)
			publication.ExpiresAt = now.Add(500 * time.Millisecond)
			if scenario.expired {
				publication.ExpiresAt = now.Add(-time.Second)
			}
			publication.ForwardingFailures = []edgequality.PassiveEndpoint{publication.Pairs[0].Left}
			if scenario.all {
				publication.ForwardingFailures = append(publication.ForwardingFailures, publication.Pairs[0].Right)
			}
			publication.ExplorationHolds = publication.ForwardingFailures
			keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
			assignment := state.record.Candidate.Assignment
			assignment.ArtifactID, assignment.ContentHash = publication.DNSArtifactID, publication.DNSDigest
			signed := testkit.Must(passiveasn.Sign(publication, keys))(t)
			runtime.view = testkit.Must(passiveasn.Verify(signed, assignment, runtime.node, keys, publication.ObservedAt))(t)
			if scenario.fixed {
				state.passiveFixed = map[string]bool{"target.example.test\x00A": true}
			}
			if scenario.rebound {
				state.record.Candidate.Assignment.FencingToken++
			}
			request := passiveASNTestQuery("", 0)
			capture := &dnsDecisionCapture{input: dnsDecisionReplay{Version: DNSDecisionSchema}}
			answer := state.answerObserved(request, "198.51.100.2:53", now, capture, runtime)
			if scenario.want == "" {
				if answer.Rcode != dns.RcodeServerFailure || len(answer.Answer) != 0 {
					t.Fatalf("expected withdrawal: %v", answer)
				}
			} else if len(answer.Answer) != 1 || answer.Answer[0].(*dns.A).A.String() != scenario.want {
				t.Fatalf("want %s, got %v", scenario.want, answer)
			}
			journal := decisionTestJournal(t)
			journal.enqueue(request, answer, capture, decisionPublicationState(state, nil), "udp", now, true)
			select {
			case pending := <-journal.queue:
				journal.append(pending)
			default:
				t.Fatal("withdrawal receipt dropped")
			}
			if replay, err := ReplayDNSDecision((*journal.records.Load())[0]); err != nil || !replay.Matched {
				t.Fatal("withdrawal did not replay", err)
			}
		})
	}
}

func TestPassiveASNWireSelectionAndReceipt(t *testing.T) {
	for _, test := range []struct {
		mode, subnet, remote, answer, reason string
		bits, scope                          uint8
		fixed                                bool
	}{
		{"active", "203.0.113.0", "198.51.100.2:53", "9.9.9.9", "passive_asn_preferred", 24, 24, false},
		{"active", "203.0.112.0", "198.51.100.2:53", "8.8.8.8", "ecs_prefix_too_broad", 23, 23, false},
		{"active", "203.0.113.0", "192.0.2.10:53", "8.8.8.8", "ecs_resolver_untrusted", 24, 24, false},
		{"active", "", "198.51.100.2:53", "8.8.8.8", "ecs_absent_or_invalid", 0, 0, false},
		{"active", "203.0.113.0", "198.51.100.2:53", "8.8.8.8", "record_not_eligible", 24, 0, true},
		{"shadow", "203.0.113.0", "198.51.100.2:53", "8.8.8.8", "passive_asn_preferred", 24, 24, false},
	} {
		t.Run(test.mode+"/"+test.reason, func(t *testing.T) {
			st, runtime, now := passiveASNTestRuntime(t, test.mode, true)
			if test.fixed {
				st.passiveFixed = map[string]bool{"target.example.test\x00A": true}
			}
			req := passiveASNTestQuery(test.subnet, test.bits)
			capture := &dnsDecisionCapture{input: dnsDecisionReplay{Version: DNSDecisionSchema}}
			ans := st.answerObserved(req, test.remote, now, capture, runtime)
			testkit.Require(t, !(ans.Rcode != dns.RcodeSuccess || len(ans.Answer) != 1 || ans.Answer[0].(*dns.A).A.String() != test.answer), "unexpected answer", ans)
			if opt := ans.IsEdns0(); opt != nil && opt.Option[0].(*dns.EDNS0_SUBNET).SourceScope != test.scope {
				t.Fatal("incorrect cache scope", opt)
			}
			journal := decisionTestJournal(t)
			journal.enqueue(req, ans, capture, decisionPublicationState(st, nil), "udp", now, true)
			select {
			case pending := <-journal.queue:
				journal.append(pending)
			default:
				t.Fatal("receipt dropped")
			}
			receipts := *journal.records.Load()
			testkit.Require(t, !(len(receipts) != 1 || len(receipts[0].Records) != 1 || receipts[0].Records[0].PassiveASN == nil || receipts[0].Records[0].PassiveASN.Reason != test.reason), "missing passive reason", receipts)
			if test.reason == "passive_asn_preferred" {
				got := receipts[0].Records[0].PassiveASN
				testkit.Require(t, !(got.EvidenceKind != "historical" || got.SharedWindows != 3 || got.ComparedChoice != "edge-b"), "missing historical provenance", got)
			}
			testkit.Require(t, !(strings.Contains(string(receipts[0].ReplayInput), "198.51.100.") || strings.Contains(string(receipts[0].ReplayInput), "203.0.113.")), "receipt contains client or resolver prefix")
			if replay, err := ReplayDNSDecision(receipts[0]); err != nil || !replay.Matched {
				t.Fatal("wire decision not replayable", err)
			}
		})
	}
}

func TestPassiveASNRefreshFollowsBindingWithoutUsingStaleEvidence(t *testing.T) {
	st, rt, now := passiveASNTestRuntime(t, "active", true)
	binding := st.passiveASNBinding()
	testkit.Require(t, !(!binding.refreshDue(binding, time.Time{}, now, nil) ||
		binding.refreshDue(binding, now.Add(-5*time.Second), now, nil) ||
		!binding.refreshDue(binding, now.Add(-15*time.Second), now, nil) ||
		binding.refreshDue(binding, now.Add(-5*time.Second+time.Nanosecond), now, rt.view) ||
		!binding.refreshDue(binding, now.Add(-5*time.Second), now, rt.view)), "refresh budget should distinguish active and pending observations")
	shadow := *rt.view
	shadow.Mode = "shadow"
	testkit.Require(t, binding.refreshDue(binding, now.Add(-15*time.Second), now, &shadow), "shadow should be polled for promotion")
	st.record.Candidate.Assignment.FencingToken++
	if updated := st.passiveASNBinding(); updated.matchesView(rt.view, now) || !updated.refreshDue(binding, now, now, rt.view) {
		t.Fatal("a new publication requires immediate refresh and cannot use the old observation")
	}
	req := passiveASNTestQuery("203.0.113.0", 24)
	resp := st.answerObserved(req, "198.51.100.2:53", now, nil, rt)
	testkit.Require(t, !(len(resp.Answer) != 1 || resp.Answer[0].(*dns.A).A.String() != "8.8.8.8"), "stale publication must keep signed baseline", resp)
}

func availabilityTestBaseline(t *testing.T, st *dnsServingState, inputReason, unavailable string, explicit bool, now time.Time) *dnsServingState {
	t.Helper()
	p := st.payload
	queryPolicy := p.Policy.DNSQueryPolicy
	record := &p.Queries[0].Records[0]
	policy := &record.AnswerPolicy
	policy.Reason = inputReason
	if inputReason == model.DNSFleetDefaultLive || inputReason == model.DNSFleetDefaultHistorical {
		policy.RankingVersion = model.DNSFleetDefaultRankingVersion
	}
	policy.Availability = &model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityVersion, OrderedEdgeIDs: []string{"edge-a", "edge-b"}, RecoverySuccesses: 2, RecoveryMinSeconds: 10}
	p.Plan.Records[0].MinimumHealthyEdges = 1
	queryPolicy.AvailabilityRoutes = []platformconfig.DNSAvailabilityRoute{{Hostname: record.Name, Policy: *policy.Availability}}
	queryPolicy.OrderedProjection.Overrides = []platformconfig.DNSOrderOverride{{NodeID: "dns-a", Hostname: record.Name, Type: record.Type, Order: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a"}}}}
	if explicit {
		queryPolicy.PhysicalRoutes = []platformconfig.PhysicalQualityRoute{{Hostname: record.Name}}
	}
	for i := range st.facts {
		fact := &st.facts[i]
		at := fact.Proof.CheckedAt
		if fact.Proof.EdgeID != unavailable {
			fact.ProbeHistory = []time.Time{at.Add(-10 * time.Second), at}
		}
	}
	st = testkit.Must(buildDNSServingState(st.record, p, st.routeID, "dns-a", "edge-group-a", st.facts, now))(t)
	return st
}

func TestFleetDefaultExploresOnlyAuthorizedUnknownCohorts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wantExplore bool
	}{
		{"mapped", true}, {"unmapped", true}, {"disabled", false}, {"shadow", false},
		{"missing ECS", false}, {"untrusted", false}, {"recovering", false}, {"held", false},
		{"failed forwarding", false}, {"known loss", false}, {"global loss", false}, {"not sampled", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, rt, now := passiveASNTestRuntime(t, "active", true)
			unavailable := ""
			if tc.name == "recovering" {
				unavailable = "edge-b"
			}
			st = availabilityTestBaseline(t, st, model.DNSFleetDefaultLive, unavailable, false, now)
			p := rt.view.Publication
			subnet := exploredPrefix(t, now)
			prefix := netip.MustParsePrefix(subnet + "/24")
			p.Bindings[0].Prefix = prefix
			remote := "198.51.100.2:53"
			pair := p.Pairs[0]
			p.Pairs = nil
			switch tc.name {
			case "unmapped":
				p.Bindings = nil
			case "disabled":
				p.CohortExploration = false
			case "shadow":
				p.Mode = "shadow"
			case "missing ECS":
				subnet = ""
			case "untrusted":
				remote = "192.0.2.2:53"
			case "held":
				p.ExplorationHolds = []edgequality.PassiveEndpoint{pair.Right}
			case "failed forwarding":
				p.ExplorationHolds = []edgequality.PassiveEndpoint{pair.Right}
				p.ForwardingFailures = p.ExplorationHolds
			case "global loss":
				for i, address := range []string{"192.0.2.0/24", "9.9.9.0/24", "1.1.1.0/24"} {
					pair.ASN = uint32(64500 + i)
					pair.Prefixes = []netip.Prefix{netip.MustParsePrefix(address)}
					pair.Preferred, pair.LeftWinWindows, pair.RightWinWindows = "edge-a", 3, 0
					p.Pairs = append(p.Pairs, pair)
					p.Bindings = append(p.Bindings, passiveasn.Binding{Prefix: pair.Prefixes[0], ASN: pair.ASN})
				}
			case "known loss":
				pair.Prefixes = []netip.Prefix{prefix}
				pair.Preferred, pair.LeftWinWindows, pair.RightWinWindows = "edge-a", 3, 0
				p.Pairs = []edgequality.PassiveASNComparison{pair}
			case "not sampled":
				subnet = cohortTestPrefix(t, now, false)
			}
			keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
			signed := testkit.Must(passiveasn.Sign(p, keys))(t)
			assignment := st.record.Candidate.Assignment
			assignment.ArtifactID, assignment.ContentHash = st.record.Candidate.Artifact.ID, st.record.Candidate.Artifact.ContentHash
			rt.view = testkit.Must(passiveasn.Verify(signed, assignment, "dns-a", keys, now))(t)
			req := passiveASNTestQuery(subnet, 24)
			receipt := captureDecision(t, st, req, remote, now, rt)
			if len(receipt.RRSet) != 1 {
				t.Fatalf("expected one answer: %v", receipt.RRSet)
			}
			if replay, err := ReplayDNSDecision(receipt); err != nil || !replay.Matched {
				t.Fatal("answer did not replay", err)
			}
			record := receipt.Records[0]
			want := "edge-a"
			if tc.wantExplore {
				want = "edge-b"
			}
			if len(record.Answered) != 1 || record.Answered[0].EdgeID != want || (record.ExplorationKind == "bounded_passive_asn_exploration") != tc.wantExplore {
				t.Fatalf("want %s, got %v (%+v)", want, record.Answered, record.PassiveASN)
			}
			rr := testkit.Must(dns.NewRR(receipt.RRSet[0]))(t)
			if tc.wantExplore && rr.Header().Ttl > 18 {
				t.Fatal("exploration outlived observation")
			}
			_, err := QualityEvidenceFromDNSDecision(receipt, now, time.Minute)
			if tc.wantExplore && err == nil {
				t.Fatal("exploration accepted as the default primary")
			}
			if !tc.wantExplore && err != nil {
				t.Fatal("baseline rejected as primary evidence", err)
			}
		})
	}
}

func TestPassiveASNCanSupersedeHealthyAvailabilityBaseline(t *testing.T) {
	for _, tc := range []struct {
		name, inputReason, unavailable, wantEdge, wantReason string
		comparison, explicit                                 bool
	}{
		{"healthy", "availability_only_quality_unavailable", "", "edge-b", "passive_asn_preferred", true, false},
		{"retained baseline", "retained_previous_verified_order_quality_unavailable", "", "edge-b", "passive_asn_preferred", true, false},
		{"fleet default with local challenger", model.DNSFleetDefaultLive, "", "edge-b", "passive_asn_preferred", true, false},
		{"fleet default without local comparison", model.DNSFleetDefaultHistorical, "", "edge-a", "retained_no_comparison", false, false},
		{"fleet default with unready primary", model.DNSFleetDefaultLive, "edge-a", "edge-b", "record_not_eligible", true, false},
		{"no usable comparison", "availability_only_quality_unavailable", "", "edge-a", "retained_no_comparison", false, false},
		{"challenger recovering", "availability_only_quality_unavailable", "edge-b", "edge-a", "retained_no_comparison", true, false},
		{"primary not ready", "availability_only_quality_unavailable", "edge-a", "edge-b", "record_not_eligible", true, false},
		{"effective fixed order", "explicit_physical_order_quality_unknown", "", "edge-a", "record_not_eligible", true, false},
		{"explicit service policy", "availability_only_quality_unavailable", "", "edge-a", "record_not_eligible", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, runtime, now := passiveASNTestRuntime(t, "active", tc.comparison)
			st = availabilityTestBaseline(t, st, tc.inputReason, tc.unavailable, tc.explicit, now)
			// Isolate the ordinary signed baseline from exploration.
			runtime.view.CohortExploration = false
			for _, transport := range []string{"udp", "tcp"} {
				req := passiveASNTestQuery("203.0.113.0", 24)
				capture := &dnsDecisionCapture{input: dnsDecisionReplay{Version: DNSDecisionSchema}}
				answer := st.answerObserved(req, "198.51.100.2:53", now, capture, runtime)
				testkit.Requiref(t, !(answer.Rcode != dns.RcodeSuccess || len(answer.Answer) != 1), "unexpected answer: %s", answer)
				journal := decisionTestJournal(t)
				journal.enqueue(req, answer, capture, decisionPublicationState(st, nil), transport, now, true)
				select {
				case pending := <-journal.queue:
					journal.append(pending)
				default:
					t.Fatal("no decision receipt")
				}
				receipt := (*journal.records.Load())[0]
				decision := receipt.Records[0]
				if len(decision.Answered) != 1 || decision.Answered[0].EdgeID != tc.wantEdge || decision.PassiveASN == nil || decision.PassiveASN.Reason != tc.wantReason {
					t.Fatalf("unexpected %s decision: answered=%v passive=%+v", transport, decision.Answered, decision.PassiveASN)
				}
				if replay, err := ReplayDNSDecision(receipt); err != nil || !replay.Matched {
					t.Fatal("wire answer did not replay", err)
				}
			}
		})
	}
}

func TestPassiveASNRejoinsOnlyAfterRouteProofRecovers(t *testing.T) {
	st, runtime, now := passiveASNTestRuntime(t, "active", true)
	zone := st.zones["example.test"]
	entries := zone.records["target.example.test"]
	entry := &entries[0]
	entry.plan.Records[0].MinimumHealthyEdges = 1
	ready := slices.Clone(entry.facts)
	entry.facts = slices.DeleteFunc(slices.Clone(ready), func(f dnsReadinessFact) bool { return f.Proof.EdgeID == "edge-b" })
	req := passiveASNTestQuery("203.0.113.0", 24)
	wantAnswer := func(at time.Time, answer string) {
		t.Helper()
		res := st.answerObserved(req, "198.51.100.2:53", at, nil, runtime)
		wire, err := res.Pack()
		var decoded dns.Msg
		testkit.Requiref(t, !(err != nil || decoded.Unpack(wire) != nil || len(decoded.Answer) != 1 || decoded.Answer[0].(*dns.A).A.String() != answer), "want %s, got %v", answer, &decoded)
	}
	wantAnswer(now, "8.8.8.8")
	entry.facts = ready
	wantAnswer(now, "9.9.9.9")
	runtime.view.ExpiresAt = now.Add(-time.Second)
	wantAnswer(now, "8.8.8.8") // lease expired; quality history did not
}

func TestPassiveASNBoundedExploration(t *testing.T) {
	st, runtime, now := passiveASNTestRuntime(t, "active", false)
	req := passiveASNTestQuery(exploredPrefix(t, now), 24)
	count := 0
	for range 20 {
		res := st.answerObserved(req, "198.51.100.2:53", now, nil, runtime)
		testkit.Require(t, len(res.Answer) == 1, res)
		if res.Answer[0].(*dns.A).A.String() == "9.9.9.9" {
			count++
		}
	}
	testkit.Requiref(t, count == 20, "stable exploration split one cohort: %d answers", count)
	count = 0
	for i := 0; i < 4096; i++ {
		ip := netip.AddrFrom4([4]byte{11, byte(i >> 8), byte(i), 0})
		if passiveExploration(netip.PrefixFrom(ip, 24), now) > 0 {
			count++
		}
	}
	testkit.Requiref(t, !(count < 140 || count > 280), "exploration exceeds expected cohort budget: %d", count)
}

func exploredPrefix(t *testing.T, now time.Time) string {
	t.Helper()
	return cohortTestPrefix(t, now, true)
}

func cohortTestPrefix(t *testing.T, now time.Time, sampled bool) string {
	t.Helper()
	for i := 0; i < 4096; i++ {
		ip := netip.AddrFrom4([4]byte{11, byte(i >> 8), byte(i), 0})
		if (passiveExploration(netip.PrefixFrom(ip, 24), now) > 0) == sampled {
			return ip.String()
		}
	}
	t.Fatal("no matching cohort")
	return ""
}

func TestPassiveASNAggregateFallbackOnWire(t *testing.T) {
	st, rt, now := passiveASNTestRuntime(t, "active", true)
	p := rt.view.Publication
	pair := p.Pairs[0]
	for i, address := range []string{"192.0.2.0/24", "9.9.9.0/24", "1.1.1.0/24"} {
		next := pair
		next.ASN += uint32(i + 1)
		next.Prefixes = []netip.Prefix{netip.MustParsePrefix(address)}
		if i == 2 {
			// This ASN disagrees. It must retain its own choice rather than
			// have the average (3 out of 4) overwrite it.
			next.LeftWinWindows, next.RightWinWindows, next.Preferred = 3, 0, "edge-a"
		}
		p.Pairs = append(p.Pairs, next)
		p.Bindings = append(p.Bindings, passiveasn.Binding{Prefix: next.Prefixes[0], ASN: next.ASN})
	}
	keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
	a, err := passiveasn.Sign(p, keys)
	mustNoErr(t, err)
	assignment := st.record.Candidate.Assignment
	assignment.ArtifactID, assignment.ContentHash = st.record.Candidate.Artifact.ID, st.record.Candidate.Artifact.ContentHash
	rt.view, err = passiveasn.Verify(a, assignment, "dns-a", keys, now)
	mustNoErr(t, err)
	for _, test := range []struct {
		subnet, remote, answer, why string
		bits                        uint8
	}{
		{"8.8.4.0", "198.51.100.2:53", "9.9.9.9", "passive_aggregate_preferred", 24},
		{"1.1.1.0", "198.51.100.2:53", "8.8.8.8", "retained_no_challenger_advantage", 24},
		{"8.8.4.0", "192.0.2.10:53", "8.8.8.8", "ecs_resolver_untrusted", 24},
		{"", "198.51.100.2:53", "9.9.9.9", "passive_aggregate_preferred", 0},
		{"0.0.0.0", "198.51.100.2:53", "8.8.8.8", "ecs_absent_or_invalid", 0},
	} {
		t.Run(test.why, func(t *testing.T) {
			req := passiveASNTestQuery(test.subnet, test.bits)
			capture := &dnsDecisionCapture{input: dnsDecisionReplay{Version: DNSDecisionSchema}}
			res := st.answerObserved(req, test.remote, now, capture, rt)
			wire, err := res.Pack()
			var decoded dns.Msg
			testkit.Requiref(t, !(err != nil || decoded.Unpack(wire) != nil || len(decoded.Answer) != 1 || decoded.Answer[0].(*dns.A).A.String() != test.answer), "unexpected wire response %v, %v", res, err)
			journal := decisionTestJournal(t)
			journal.enqueue(req, res, capture, decisionPublicationState(st, nil), "tcp", now, true)
			select {
			case pending := <-journal.queue:
				journal.append(pending)
			default:
				t.Fatal("missing receipt")
			}
			receipt := (*journal.records.Load())[0]
			decision := receipt.Records[0].PassiveASN
			testkit.Require(t, !(decision == nil || decision.Reason != test.why), "wrong decision", decision)
			if test.why == "passive_aggregate_preferred" {
				opt := decoded.IsEdns0()
				testkit.Require(t, !(decision.AggregateASNs != 4 || decision.AggregateSupportingASNs != 3 || decision.ASN != 0 || decision.EvidenceKind != "historical" || test.subnet == "" && opt != nil || test.subnet != "" && (opt == nil || opt.Option[0].(*dns.EDNS0_SUBNET).SourceScope != 24)), "lost aggregate evidence or unsafe scope", decision, opt)
			}
			if replay, err := ReplayDNSDecision(receipt); err != nil || !replay.Matched {
				t.Fatal("receipt did not replay", err)
			}
		})
	}
}

func TestPassiveASNExploresTrustedColdPrefixesWithoutOverridingFixedRecords(t *testing.T) {
	st, rt, now := passiveASNTestRuntime(t, "active", false)
	req := passiveASNTestQuery(exploredPrefix(t, now), 24)
	for _, fixed := range []bool{false, true} {
		st.passiveFixed = map[string]bool{"target.example.test\x00A": fixed}
		got := st.answerObserved(req, "198.51.100.2:53", now, nil, rt)
		expect := "9.9.9.9"
		if fixed {
			expect = "8.8.8.8"
		}
		testkit.Require(t, !(len(got.Answer) != 1 || got.Answer[0].(*dns.A).A.String() != expect), "cold exploration violated the policy", got)
	}
}

func TestPassiveASNDoesNotExploreAFrontWithAnActiveHold(t *testing.T) {
	st, rt, now := passiveASNTestRuntime(t, "active", false)
	p := rt.view.Publication
	p.ExplorationHolds = []edgequality.PassiveEndpoint{{EdgeID: "edge-b", GroupID: "edge-group-b", Address: "9.9.9.9"}}
	keys := bundleauth.NewKeyring("test-key", "test-id", "", "", nil)
	signed := testkit.Must(passiveasn.Sign(p, keys))(t)
	assignment := st.record.Candidate.Assignment
	assignment.ArtifactID, assignment.ContentHash = st.record.Candidate.Artifact.ID, st.record.Candidate.Artifact.ContentHash
	rt.view = testkit.Must(passiveasn.Verify(signed, assignment, "dns-a", keys, now))(t)
	query := passiveASNTestQuery(exploredPrefix(t, now), 24)
	capture := &dnsDecisionCapture{input: dnsDecisionReplay{Version: DNSDecisionSchema}}
	resp := st.answerObserved(query, "198.51.100.2:53", now, capture, rt)
	testkit.Require(t, !(len(resp.Answer) != 1 || resp.Answer[0].(*dns.A).A.String() != "8.8.8.8"), "held Front received exploration", resp)
}

func TestPassiveASNRequiresSelectedFullAssignment(t *testing.T) {
	st, runtime, _ := passiveASNTestRuntime(t, "shadow", true)
	full := st.record.Candidate.Assignment
	full.ArtifactID = st.record.Candidate.Artifact.ID
	full.ContentHash = st.record.Candidate.Artifact.ContentHash
	var service Service
	for _, channel := range []string{model.PlatformArtifactReleaseChannelGray, model.PlatformArtifactReleaseChannelShadow, ""} {
		other := full
		other.ReleaseChannel = channel
		st.record.Candidate.Assignment = other
		service.platformServing.Store(st)
		service.passiveASNView.Store(runtime.view)
		// No client or credentials are configured. A request would fail.
		if err := service.refreshPassiveASNDNS(t.Context()); err != nil {
			t.Fatalf("%q attempted to discover a full-only observation: %v", channel, err)
		}
		if service.passiveASNView.Load() != nil || passiveAssignmentMatches(st, full) {
			t.Fatalf("%q retained a full observation", channel)
		}
		st.record.Candidate.Assignment = full
		if passiveAssignmentMatches(st, other) {
			t.Fatalf("selection changed to %q during discovery", channel)
		}
		if !st.passiveASNDynamic() || !passiveAssignmentMatches(st, full) {
			t.Fatalf("promotion from %q did not restore eligibility", channel)
		}
	}
}

func TestAvailabilityMigrationCompilesAndReplaysSinglePrimary(t *testing.T) {
	st, rt, now := passiveASNTestRuntime(t, "active", false)
	st = availabilityTestBaseline(t, st, "availability_only_quality_unavailable", "", false, now)
	payload := st.payload
	rec := payload.Queries[0].Records[0]
	zone := payload.Queries[0].Zone
	node := payload.Queries[0].NodeID
	group := payload.Queries[0].EdgeGroupID
	query := payload.Policy.DNSQueryPolicy
	query.OrderedProjection.Overrides = nil
	global := []platformconfig.DNSIntent{{Hostname: rec.Name, Type: "A", Values: rec.Values, TTL: 60, Status: model.EdgeRouteStatusActive}}
	view := platformconfig.DNSConsumerView{NodeID: node, EdgeGroupID: group, Zone: zone, ProbeLabel: "probe",
		Records: []platformconfig.DNSIntent{{Hostname: "probe." + zone, Type: "A", Values: []string{"1.1.1.1"}, TTL: 60, RecordKind: model.EdgeDNSRecordKindProbe, Status: model.EdgeRouteStatusActive, EdgeGroupID: group}}}
	fact := platformconfig.DNSSelectionObservation{NodeID: node, Hostname: rec.Name, Type: "A", SourceGeneration: "generation", SourceDigest: "sha256:" + strings.Repeat("a", 64), ObservedAt: now, Reason: rec.AnswerPolicy.Reason}
	for _, c := range rec.Candidates {
		fact.Candidates = append(fact.Candidates, platformconfig.DNSSelectionCandidate{IP: c.IP, EdgeID: c.EdgeID, EdgeGroupID: c.EdgeGroupID, Weight: 100})
	}
	order := rec.AnswerPolicy.PhysicalOrder
	payload.Policy.DNSAnswerRules = []platformconfig.DNSAnswerRule{{NodeID: node, Hostname: rec.Name, Type: "A", TTLSeconds: 60, SelectionMode: model.DNSAnswerPolicyKindPhysicalOrder, PhysicalOrder: order}}
	single := *rec.AnswerPolicy.Availability
	dual := single
	dual.Version, dual.MaxAnswers = model.DNSAvailabilityRedundantVersion, 2
	serve := func(policy model.DNSAvailabilityPolicy) DNSDecisionReceipt {
		t.Helper()
		query.AvailabilityRoutes[0].Policy = policy
		snapshot := platformconfig.RuntimeSnapshot{CapturedAt: &now, DNSSelections: []platformconfig.DNSSelectionObservation{fact}}
		payload.Queries = testkit.Must(platformconfig.CompileDNSQueryViews(global, []platformconfig.DNSConsumerView{view}, payload.Plan, snapshot, payload.Policy))(t)
		current := testkit.Must(buildDNSServingState(st.record, payload, st.routeID, node, group, st.facts, now))(t)
		receipt := captureDecision(t, current, passiveASNTestQuery("", 0), "198.51.100.2:53", now, rt)
		if replay, err := ReplayDNSDecision(receipt); err != nil || !replay.Matched || receipt.RCode != dns.RcodeSuccess {
			t.Fatalf("invalid migration response: %v, %v", receipt.RRSet, err)
		}
		return receipt
	}
	verifyDual := func() {
		t.Helper()
		receipt := serve(dual)
		if len(receipt.RRSet) != 2 {
			t.Fatalf("missing redundant answer: %v", receipt.RRSet)
		}
		if _, err := QualityEvidenceFromDNSDecision(receipt, now, time.Minute); err == nil {
			t.Fatal("accepted redundant answer as a physical primary")
		}
	}
	verifyDual()
	baseline := testkit.Must(QualityEvidenceFromDNSDecision(serve(single), now, time.Minute))(t)
	if baseline.EdgeID != "edge-a" || len(baseline.Candidates) != 2 {
		t.Fatal("single answer lost baseline or authorized challenger")
	}
	order.OrderedEdgeIDs = []string{"edge-b", baseline.EdgeID}
	fact.RankingVersion, fact.Reason = model.DNSFleetDefaultRankingVersion, model.DNSFleetDefaultLive
	promoted := testkit.Must(QualityEvidenceFromDNSDecision(serve(single), now, time.Minute))(t)
	if promoted.EdgeID != "edge-b" {
		t.Fatal("confirmed promotion did not become the next primary")
	}
	order.OrderedEdgeIDs = slices.Clone(single.OrderedEdgeIDs)
	fact.RankingVersion, fact.Reason = "", rec.AnswerPolicy.Reason
	verifyDual()
}
