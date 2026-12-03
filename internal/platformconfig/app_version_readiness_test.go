package platformconfig

import (
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestAppVersionReadinessReplacesExactProofAcrossAliasesAndFamilies(t *testing.T) {
	const host, group = "owner.example.test", "edge-group-a"
	policy := &DNSReadinessPolicy{ProbeIntervalSeconds: 10, ProbeTimeoutSeconds: 2, FactFreshnessSeconds: 30, MaxConcurrency: 2, MaxProbes: 8}
	before, after := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	probe := func(path, family string) DNSReadinessProbe {
		a := "93.184.216.34"
		if family == "AAAA" {
			a = "2606:4700:4700::1111"
		}
		p := DNSReadinessProbe{EdgeID: "edge-a", EdgeGroupID: group, Address: a, Hostname: host, Path: path,
			RouteDigest: before, FactMaxAgeSeconds: 20}
		p.ID, _ = DNSReadinessProbeID(p)
		return p
	}
	v4, v6, sibling := probe("/api", "A"), probe("/api", "AAAA"), probe("/", "A")
	records := func() []DNSReadinessRecord {
		t4 := DNSReadinessTarget{EdgeID: v4.EdgeID, EdgeGroupID: group, Address: v4.Address, Family: "A",
			ProbeIDs: []string{sibling.ID, v4.ID}, FailureDomains: map[string]string{"provider": "alpha"}, RequireSinglePublication: true}
		t6 := DNSReadinessTarget{EdgeID: v6.EdgeID, EdgeGroupID: group, Address: v6.Address, Family: "AAAA", ProbeIDs: []string{v6.ID}}
		return []DNSReadinessRecord{
			{Hostname: host, MinimumHealthyEdges: 1, RequireDualStack: true, Targets: []DNSReadinessTarget{t4, t6}},
			{Hostname: "alias.example.test", MinimumHealthyEdges: 1, Targets: []DNSReadinessTarget{t4}},
		}
	}
	base := &DNSReadinessPlan{Probes: []DNSReadinessProbe{v4, v6, sibling}, Records: records()}
	edit := AppVersionReadinessEdit{host, "/api", group, before, after}
	got, err := ComposeAppVersionReadiness(base, policy, []AppVersionReadinessEdit{edit})
	if err != nil {
		t.Fatal(err)
	}
	p4, p6 := v4, v6
	for _, p := range []*DNSReadinessProbe{&p4, &p6} {
		p.RouteDigest = after
		p.ID, _ = DNSReadinessProbeID(*p)
	}
	if p4.ID == v4.ID || p6.ID == v6.ID || p4.RouteDigest != after || p6.RouteDigest != after ||
		!slices.Contains(got.Probes, p4) || !slices.Contains(got.Probes, p6) || !slices.Contains(got.Probes, sibling) {
		t.Fatalf("not an exact version-only substitution: %+v", got.Probes)
	}
	if !slices.Equal(got.Records[0].Targets[0].ProbeIDs, uniqueSorted([]string{sibling.ID, p4.ID})) ||
		!slices.Equal(got.Records[0].Targets[1].ProbeIDs, []string{p6.ID}) ||
		!slices.Equal(got.Records[1].Targets[0].ProbeIDs, uniqueSorted([]string{sibling.ID, p4.ID})) ||
		!got.Records[0].RequireDualStack || !got.Records[1].Targets[0].RequireSinglePublication {
		t.Fatalf("lost alias or address-family requirement: %+v", got.Records)
	}
	planned, delta, err := planAppVersionDNSDelta(base, policy, []AppVersionReadinessEdit{edit})
	if err != nil || !reflect.DeepEqual(planned, got) {
		t.Fatal(err)
	}
	replayed, scope, err := ApplyAppVersionDNSDelta(base, policy, *delta)
	if err != nil || !reflect.DeepEqual(replayed, got) || len(scope.Records) != 2 || len(scope.Probes) != 3 ||
		!slices.Contains(scope.Probes, sibling) {
		t.Fatalf("replay lost an alias, address family or unchanged quorum sibling: %+v (%v)", scope, err)
	}
	for _, alter := range []struct {
		name string
		edit func(*DNSReadinessPlan)
	}{
		{"missing alias", func(p *DNSReadinessPlan) { p.Records = p.Records[:1] }},
		{"missing AAAA", func(p *DNSReadinessPlan) {
			p.Records[0].Targets = p.Records[0].Targets[:1]
			p.Probes = slices.DeleteFunc(p.Probes, func(p DNSReadinessProbe) bool { return p.ID == v6.ID })
		}},
		{"missing sibling", func(p *DNSReadinessPlan) {
			for i := range p.Records {
				p.Records[i].Targets[0].ProbeIDs = []string{v4.ID}
			}
			p.Probes = slices.DeleteFunc(p.Probes, func(p DNSReadinessProbe) bool { return p.ID == sibling.ID })
		}},
		{"different quorum", func(p *DNSReadinessPlan) {
			p.Records[1].MinimumHealthyEdges++
		}},
	} {
		t.Run(alter.name, func(t *testing.T) {
			foreign := cloneAppVersionReadinessPlan(base)
			alter.edit(foreign)
			if err := ValidateDNSReadinessPlan(foreign, policy); err != nil {
				t.Fatal("invalid test fixture:", err)
			}
			if next, observe, err := ApplyAppVersionDNSDelta(foreign, policy, *delta); next != nil || observe != nil ||
				!errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatalf("incomplete predecessor accepted: %v %v %v", next, observe, err)
			}
		})
	}
	tampered := *delta
	tampered.AfterDigest = tampered.BeforeDigest
	if next, observe, err := ApplyAppVersionDNSDelta(base, policy, tampered); next != nil || observe != nil ||
		!errors.Is(err, ErrAppVersionChangeNotIsolated) {
		t.Fatal("forged successor closure accepted:", err)
	}
	scope.Records[0].Targets[0].ProbeIDs[0] = "tampered"
	if !reflect.DeepEqual(replayed, got) {
		t.Fatal("mutating the observation closure changed the full plan")
	}
	inverse := AppVersionReadinessEdit{host, "/api", group, after, before}
	back, err := ComposeAppVersionReadiness(got, policy, []AppVersionReadinessEdit{inverse})
	want := cloneAppVersionReadinessPlan(base)
	slices.SortFunc(want.Probes, func(a, b DNSReadinessProbe) int { return strings.Compare(a.ID, b.ID) })
	for i := range want.Records {
		for j := range want.Records[i].Targets {
			slices.Sort(want.Records[i].Targets[j].ProbeIDs)
		}
	}
	if err != nil || !reflect.DeepEqual(back, want) {
		t.Fatalf("failed to recover exact requirements: %v", err)
	}
	got.Records[0].Targets[0].FailureDomains["provider"] = "different"
	got.Records[1].Targets[0].ProbeIDs[0] = "different"
	if !reflect.DeepEqual(base.Records, records()) {
		t.Fatal("mutating the result altered the signed baseline")
	}

	for name, edits := range map[string][]AppVersionReadinessEdit{
		"wrong predecessor": {{host, "/api", group, after, before}},
		"extra group":       {edit, {host, "/api", "edge-group-b", before, after}},
		"wrong group":       {{host, "/api", "edge-group-b", before, after}},
		"unknown path":      {{host, "/missing", group, before, after}},
		"duplicate":         {edit, edit},
		"no-op":             {{host, "/api", group, before, before}},
	} {
		t.Run(name, func(t *testing.T) {
			if out, err := ComposeAppVersionReadiness(base, policy, edits); out != nil || !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatalf("unsafe predecessor accepted: %v %v", out, err)
			}
		})
	}

	// A mixed authority must not inherit the ordinary application's proof.
	foreign := v6
	foreign.CellPublicationDigest = before
	foreign.ID, _ = DNSReadinessProbeID(foreign)
	base.Probes[1] = foreign
	base.Records[0].Targets[1].ProbeIDs[0] = foreign.ID
	if err := ValidateDNSReadinessPlan(base, policy); err != nil {
		t.Fatalf("invalid mixed-authority test fixture: %v", err)
	}
	if out, err := ComposeAppVersionReadiness(base, policy, []AppVersionReadinessEdit{edit}); out != nil || !errors.Is(err, ErrAppVersionChangeNotIsolated) {
		t.Fatalf("independent cell proof replaced: %v %v", out, err)
	}
}

func TestPlanAppVersionReadinessMatchesFullCompiler(t *testing.T) {
	req := consumerPlacementFixture()
	now := *req.RuntimeSnapshot.CapturedAt
	route := &req.Intent.Routes[0]
	route.PathPrefix = "/api"
	route.Status = model.EdgeRouteStatusActive
	route.UpstreamKind = model.EdgeRouteUpstreamKindKubernetesService
	route.UpstreamScope = model.EdgeRouteUpstreamScopeCluster
	route.RuntimeID = "cluster"
	route.ServicePort = 8080
	sibling := RouteIntent{Hostname: route.Hostname, PathPrefix: "/", AppID: "sibling", TenantID: route.TenantID,
		Enabled: true, Status: model.EdgeRouteStatusActive, RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamURL: "http://sibling:8080"}
	compile := func() ([]CompiledRoute, DNSArtifactPayload, CompileResult) {
		t.Helper()
		result, err := Compile(req)
		if err != nil {
			t.Fatal(err)
		}
		artifact, err := globalProposalArtifact(result.DNSArtifact, model.PlatformArtifactKindDNSAnswerBundle)
		if err != nil {
			t.Fatal(err)
		}
		result.DNSArtifact = artifact
		dns, err := DecodeDNSArtifact(artifact)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(result.RouteArtifact.Content["routes"])
		var rows []CompiledRoute
		if err != nil || json.Unmarshal(raw, &rows) != nil || len(rows) != 2 || rows[1].AppID != route.AppID {
			t.Fatal("unexpected compiled application path", err)
		}
		return rows[1:], dns, result
	}
	req.Policy.Scope = GlobalScopeKey
	req.Intent.Scope = GlobalScopeKey
	req.Intent.DNS[0].Application.IPv4Policy = "dual_stack_required"
	req.Intent.DNS[0].Application.IPv6Policy = "dual_stack_required"
	rec := req.Intent.DNS[0]
	alias := DNSIntent{Hostname: "alias.example.test", Type: "FUGUE_ROUTE", TTL: rec.TTL, AppID: rec.AppID, TenantID: rec.TenantID,
		Route: &DNSRouteIntent{DNSApplicationIntent: *rec.Application, Hostnames: []string{route.Hostname},
			Bindings: []DNSRouteBinding{{Hostname: route.Hostname, PathPrefix: "/api", AppID: route.AppID},
				{Hostname: route.Hostname, PathPrefix: "/", AppID: sibling.AppID}}}}
	primary := alias
	primary.Hostname = route.Hostname
	req.Intent.DNS = []DNSIntent{primary, alias}
	rule, selection := req.Policy.DNSAnswerRules[0], req.RuntimeSnapshot.DNSSelections[0]
	req.Policy.DNSAnswerRules, req.RuntimeSnapshot.DNSSelections = nil, nil
	for _, name := range []string{primary.Hostname, alias.Hostname} {
		for _, family := range []string{"A", "AAAA"} {
			r, s := rule, selection
			r.Hostname, r.Type, s.Hostname, s.Type = name, family, name, family
			if family == "AAAA" {
				s.Candidates, s.ScopedCandidates = slices.Clone(s.Candidates), nil
				for i := range s.Candidates {
					s.Candidates[i].IP = req.RuntimeSnapshot.DNSEdgeEndpoints[i].AAAA[0]
				}
			}
			req.Policy.DNSAnswerRules = append(req.Policy.DNSAnswerRules, r)
			req.RuntimeSnapshot.DNSSelections = append(req.RuntimeSnapshot.DNSSelections, s)
		}
	}
	req.RuntimeSnapshot.Releases = []ReleaseObservation{
		{ID: "stable", AppID: route.AppID, TenantID: route.TenantID, RuntimeID: route.RuntimeID, Status: model.EdgeRouteStatusActive,
			UpstreamURL: "http://stable:8080", DeploymentGeneration: "stable-image", ObservedAt: now},
		{ID: "candidate", AppID: route.AppID, TenantID: route.TenantID, RuntimeID: route.RuntimeID, Status: model.EdgeRouteStatusActive,
			UpstreamURL: "http://candidate:8080", DeploymentGeneration: "candidate-image", ObservedAt: now},
	}
	route.CachePolicyID = "asset-cache"
	req.Intent.CachePolicies = []model.CachePolicy{{ID: route.CachePolicyID, Kind: model.CachePolicyKindStaticAssets}}
	route.DeploymentGeneration, route.CacheNamespace = "stable-image", route.AppID+"_stable-image"
	req.Intent.Routes = append(req.Intent.Routes, sibling)
	route = &req.Intent.Routes[0]
	stable := TrafficPolicyConstraint{ID: "traffic", AppID: route.AppID, TenantID: route.TenantID, Mode: model.AppTrafficModeSingle, StableReleaseID: "stable", StableWeight: 100}
	canary := stable
	canary.Mode, canary.CandidateReleaseID, canary.CandidateWeight, canary.StableWeight = model.AppTrafficModeCanary, "candidate", 20, 80
	fullCanary := canary
	fullCanary.CandidateWeight, fullCanary.StableWeight = 100, 0
	promoted := stable
	promoted.StableReleaseID = "candidate"
	req.Policy.TrafficConstraints = []TrafficPolicyConstraint{stable}
	rows, prior, baseline := compile()
	priorIntent := NormalizePlatformIntent(req.Intent)
	plan := prior.ReadinessPlan
	if len(plan.Probes) != 8 || len(plan.Records) != 2 || len(prior.Records) != 4 {
		t.Fatalf("fixture did not exercise both names, address families and paths: %+v", plan)
	}
	for _, phase := range []struct {
		name, epoch string
		policy      TrafficPolicyConstraint
	}{{"canary", "candidate-image", canary}, {"adjust", "candidate-image", fullCanary},
		{"promote", "candidate-image", promoted}, {"rollback", "stable-image", stable}} {
		t.Run(phase.name, func(t *testing.T) {
			req.Policy.TrafficConstraints = []TrafficPolicyConstraint{phase.policy}
			route.DeploymentGeneration, route.CacheNamespace = phase.epoch, route.AppID+"_"+phase.epoch
			nextRows, next, successor := compile()
			full := next.ReadinessPlan
			proofs, err := PlanAppVersionProofs(priorIntent, baseline.RouteArtifact, prior, phase.policy, route.RuntimeID, phase.epoch, rows, nextRows)
			if err != nil {
				t.Fatal(err)
			}
			delta := proofs.DNS
			if !reflect.DeepEqual(delta, full) {
				t.Fatalf("scoped requirements differ from full compiler\n got %+v\nwant %+v", delta, full)
			}
			if proofs.DNSDelta == nil {
				t.Fatal("changed DNS proofs have no executable delta")
			}
			replayed, observe, err := ApplyAppVersionDNSDelta(plan, prior.Policy.DNSReadiness, *proofs.DNSDelta)
			if err != nil || !reflect.DeepEqual(replayed, full) || len(observe.Records) != 2 || len(observe.Probes) != 8 {
				t.Fatalf("DNS delta failed to replay all alias and family proofs: %+v %v", observe, err)
			}
			routes, err := json.Marshal(proofs.Route)
			wantRoutes, marshalErr := json.Marshal(successor.RouteArtifact.Content["routes"])
			var want []CompiledRoute
			if err != nil || marshalErr != nil || json.Unmarshal(wantRoutes, &want) != nil || !reflect.DeepEqual(proofs.Route, want) {
				t.Fatalf("scoped routes differ from full compiler: %s", routes)
			}
			if !reflect.DeepEqual(proofs.Policy, next.Policy) {
				t.Fatal("scoped policy differs from full compiler")
			}
			if !reflect.DeepEqual(prior.Records, next.Records) || !reflect.DeepEqual(prior.QueryViews, next.QueryViews) ||
				!reflect.DeepEqual(prior.ConsumerViews, next.ConsumerViews) {
				t.Fatal("version edit changed DNS wire records or query selection")
			}
			if reflect.DeepEqual(plan, delta) {
				t.Fatal("DNS readiness still expects the predecessor's route")
			}
			if _, err := PlanAppVersionProofs(priorIntent, successor.RouteArtifact, prior, phase.policy, route.RuntimeID, phase.epoch, rows, nextRows); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("route from a different publication was accepted", err)
			}
			foreignIntent := NormalizePlatformIntent(req.Intent)
			foreignIntent.Generation += "-foreign"
			if _, err := PlanAppVersionProofs(foreignIntent, baseline.RouteArtifact, prior, phase.policy, route.RuntimeID, phase.epoch, rows, nextRows); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("intent from a different publication was accepted", err)
			}
			wrongRelease := slices.Clone(nextRows)
			wrongRelease[0].Upstreams = slices.Clone(nextRows[0].Upstreams)
			wrongRelease[0].Upstreams[0].ReleaseID = "unrequested-release"
			if _, err := PlanAppVersionProofs(priorIntent, baseline.RouteArtifact, prior, phase.policy, route.RuntimeID, phase.epoch, rows, wrongRelease); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("route not selected by the desired traffic policy was accepted", err)
			}
			baseRequest := CompileRequest{Intent: priorIntent, RuntimeSnapshot: baseline.InputSnapshot}
			at := now.Add(time.Second)
			facts := slices.Clone(req.RuntimeSnapshot.Releases)
			facts = slices.DeleteFunc(facts, func(o ReleaseObservation) bool {
				return (phase.policy.StableWeight == 0 || o.ID != phase.policy.StableReleaseID) &&
					(phase.policy.CandidateWeight == 0 || o.ID != phase.policy.CandidateReleaseID)
			})
			for i := range facts {
				facts[i].ObservedAt = at
			}
			candidate, err := CompileAppVersionCandidate(baseRequest, baseline.RouteArtifact, baseline.DNSArtifact, baseline.TLSArtifact,
				phase.policy, route.RuntimeID, phase.epoch, rows, nextRows, facts, at)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(candidate.InputSnapshot.DNSEdgeEndpoints, baseline.InputSnapshot.DNSEdgeEndpoints) ||
				!reflect.DeepEqual(candidate.InputSnapshot.DNSSelections, baseline.InputSnapshot.DNSSelections) {
				t.Fatal("app compile renewed unrelated observation evidence")
			}
			expiry := now.Add(time.Duration(prior.Policy.MaxStaleSeconds) * time.Second)
			if _, err := CompileAppVersionCandidate(baseRequest, baseline.RouteArtifact, baseline.DNSArtifact, baseline.TLSArtifact,
				phase.policy, route.RuntimeID, phase.epoch, rows, nextRows, facts, expiry); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("app compile accepted expired global inputs", err)
			}
			foreignFacts := slices.Clone(facts)
			foreignFacts[0].DeploymentGeneration = "different-workload"
			if _, err := CompileAppVersionCandidate(baseRequest, baseline.RouteArtifact, baseline.DNSArtifact, baseline.TLSArtifact,
				phase.policy, route.RuntimeID, phase.epoch, rows, nextRows, foreignFacts, at); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("app compile accepted evidence for another workload", err)
			}
			missingQuality := baseline.DNSArtifact
			missingQuality.Metadata = maps.Clone(missingQuality.Metadata)
			missingQuality.Metadata[QualityEvidenceDigestMetadata] = "sha256:" + strings.Repeat("e", 64)
			if _, err := CompileAppVersionCandidate(baseRequest, baseline.RouteArtifact, missingQuality, baseline.TLSArtifact,
				phase.policy, route.RuntimeID, phase.epoch, rows, nextRows, facts, at); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("app compile dropped signed predecessor quality evidence", err)
			}
			baseRequest.RuntimeSnapshot.DNSEdgeEndpoints = nil
			if _, err := CompileAppVersionCandidate(baseRequest, baseline.RouteArtifact, baseline.DNSArtifact, baseline.TLSArtifact,
				phase.policy, route.RuntimeID, phase.epoch, rows, nextRows, facts, at); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatal("app compile accepted unbound observations", err)
			}
			plan, rows, prior, baseline = full, nextRows, next, successor
			priorIntent = NormalizePlatformIntent(req.Intent)
		})
	}
}
