package dnsserver

import (
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
	"github.com/miekg/dns"
)

func TestDNSApplicationVersionTransitionRequiresAliasAndBothFamilies(t *testing.T) {
	const host, alias, group = "app.example.test", "alias.example.test", "edge-group-a"
	const node, edge = "dns-a", "edge-a"
	type family struct {
		kind, address string
		query         uint16
	}
	families := []family{{"A", "8.8.8.8", dns.TypeA}, {"AAAA", "2001:4860:4860::8888", dns.TypeAAAA}}
	now := time.Now().UTC()
	priorDigest, nextDigest, siblingDigest := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64), "sha256:"+strings.Repeat("c", 64)
	policy := platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 10, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 30, MaxConcurrency: 2, MaxProbes: 8}
	plan := platformconfig.DNSReadinessPlan{}
	view := platformconfig.DNSQueryView{NodeID: node, EdgeGroupID: group, Zone: "example.test"}
	requirement := platformconfig.DNSReadinessRecord{Hostname: host, MinimumHealthyEdges: 1, RequireDualStack: true}
	for _, f := range families {
		target := platformconfig.DNSReadinessTarget{EdgeID: edge, EdgeGroupID: group, Address: f.address, Family: f.kind}
		for _, path := range []string{"/", "/api"} {
			probe := platformconfig.DNSReadinessProbe{EdgeID: edge, EdgeGroupID: group, Address: f.address, Hostname: host, Path: path, RouteDigest: siblingDigest}
			if path == "/api" {
				probe.RouteDigest = priorDigest
			}
			probe.ID, _ = platformconfig.DNSReadinessProbeID(probe)
			plan.Probes = append(plan.Probes, probe)
			target.ProbeIDs = append(target.ProbeIDs, probe.ID)
		}
		requirement.Targets = append(requirement.Targets, target)
		for _, name := range []string{host, alias} {
			view.Records = append(view.Records, model.EdgeDNSRecord{Name: name, Type: f.kind, TTL: 60, Values: []string{f.address},
				AppID: "app", TenantID: "tenant",
				AnswerPolicy: model.DNSAnswerPolicy{PolicyKind: model.DNSAnswerPolicyKindPhysicalOrder, HealthRequired: true, RouteReadyRequired: true,
					PhysicalOrder: &model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{edge}}},
				Candidates: []model.EdgeDNSAnswerCandidate{{IP: f.address, EdgeID: edge, EdgeGroupID: group, Weight: 100}}})
		}
	}
	plan.Records = []platformconfig.DNSReadinessRecord{requirement, requirement}
	plan.Records[1].Hostname = alias
	p := dnsServingPayload{Plan: &plan, Queries: []platformconfig.DNSQueryView{view}, Policy: platformconfig.PolicySnapshot{
		MaxStaleSeconds: 3600, DNSReadiness: &policy,
		DNSAuthorities:    []platformconfig.DNSAuthorityPolicy{{NodeID: node, Zone: view.Zone, Nameservers: []string{"ns.example.test"}, TTLSeconds: 60}},
		DNSClientPolicies: []platformconfig.DNSClientPolicy{{NodeID: node}},
		TrafficConstraints: []platformconfig.TrafficPolicyConstraint{{ID: "traffic", TenantID: "tenant", AppID: "app",
			Mode: model.AppTrafficModeCanary, StableReleaseID: "old", CandidateReleaseID: "new", StableWeight: 95, CandidateWeight: 5}},
	}}
	next := p
	next.Policy.TrafficConstraints = slices.Clone(p.Policy.TrafficConstraints)
	next.Policy.TrafficConstraints[0].StableWeight, next.Policy.TrafficConstraints[0].CandidateWeight = 75, 25
	var err error
	next.Plan, err = platformconfig.ComposeAppVersionReadiness(p.Plan, &policy, []platformconfig.AppVersionReadinessEdit{
		{Hostname: host, Path: "/api", EdgeGroupID: group, BeforeDigest: priorDigest, AfterDigest: nextDigest},
	})
	if err != nil {
		t.Fatal(err)
	}
	previous := dnsServingCheckpoint{Positive: true, AppliedAt: now.Add(-time.Minute), Candidate: dnsPlatformCandidate{
		Release: model.PlatformArtifactRelease{ID: "previous", ReleasedAt: now.Add(-time.Minute)},
	}}
	successor := dnsPlatformCandidate{Release: model.PlatformArtifactRelease{ID: "successor", ReleasedAt: now}}
	old, err := buildDNSServingState(previous, p, "route-before", node, group, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	hosts := dnsTransitionRecords(old, &dnsReleaseBridge{payload: next, candidate: successor})
	if !hosts[host] || !hosts[alias] {
		t.Fatalf("signed version-only successor did not cover direct and alias records: %v", hosts)
	}
	for _, missing := range []string{"none", "old-version", "ipv6", "sibling"} {
		t.Run(missing, func(t *testing.T) {
			var facts []dnsReadinessFact
			for _, probe := range next.Plan.Probes {
				if missing == "ipv6" && net.ParseIP(probe.Address).To4() == nil || missing == "sibling" && probe.Path == "/" {
					continue
				}
				digest := probe.RouteDigest
				if missing == "old-version" && probe.Path == "/api" {
					digest = priorDigest
				}
				facts = append(facts, dnsReadinessFact{ProbeID: probe.ID, Ready: true, Proof: routeprobe.Proof{
					Digest: digest, Version: "serving", EdgeID: probe.EdgeID, GroupID: probe.EdgeGroupID,
					CheckedAt: now.Add(-time.Second), ValidUntil: now.Add(20 * time.Second),
				}})
			}
			state, err := buildDNSServingState(dnsServingCheckpoint{AppliedAt: now, Candidate: successor}, next, "route-after", node, group, facts, now)
			if err != nil {
				t.Fatal(err)
			}
			retained := *old
			retained.transition = &dnsRecordTransition{state: state, hosts: hosts}
			for _, name := range []string{host, alias} {
				for _, f := range families {
					q := new(dns.Msg)
					q.SetQuestion(dns.Fqdn(name), f.query)
					got := retained.answer(q, "", now)
					if missing == "none" {
						if got.Rcode != dns.RcodeSuccess || len(got.Answer) != 1 {
							t.Fatalf("%s %s did not use complete successor proof: %v", name, f.kind, got)
						}
						if expired := retained.answer(q, "", now.Add(30*time.Second)); expired.Rcode != dns.RcodeServerFailure {
							t.Fatalf("%s %s renewed expired proof: %v", name, f.kind, expired)
						}
					} else if got.Rcode != dns.RcodeServerFailure || len(got.Answer) != 0 {
						t.Fatalf("%s %s served without complete successor proof: %v", name, f.kind, got)
					}
				}
			}
			if retained.record.Candidate.Release.ID != previous.Candidate.Release.ID || state.record.Positive {
				t.Fatal("per-record answers promoted whole-release state")
			}
		})
	}
}
