package platformproducer_test

import (
	"reflect"
	"slices"
	"testing"

	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testfixture/celldns"
)

// Exercise the independent DNS producer too: it must consume the new exact
// global route and DNS artifacts, not a version edit addressed to global DNS.
func TestDNSProducerRebindsVersionProofForAliasAndDualStack(t *testing.T) {
	p, req, src := dnsProducerFixture(t)
	const alias = "alias.example.test"
	record := src.Intent.DNS[0]
	options := *record.Application
	options.IPv4Policy, options.IPv6Policy = "dual_stack_required", "dual_stack_required"
	record.Application = &options
	target := record
	target.Hostname, target.Type, target.RecordKind = alias, "FUGUE_ROUTE", "custom-domain-target"
	target.Values, target.Application = nil, nil
	target.Route = &pc.DNSRouteIntent{DNSApplicationIntent: options, Hostnames: []string{record.Hostname}}
	src.Intent.DNS = []pc.DNSIntent{record, target}

	rule := src.Policy.DNSAnswerRules[0]
	selection := src.RuntimeSnapshot.DNSSelections[0]
	v6Candidates := slices.Clone(selection.Candidates)
	v6 := []string{"2001:4860:4860::8888", "2606:4700:4700::1111"}
	for i := range src.RuntimeSnapshot.DNSEdgeEndpoints {
		endpoint := &src.RuntimeSnapshot.DNSEdgeEndpoints[i]
		endpoint.AAAA = []string{v6[i]}
		for j := range v6Candidates {
			if v6Candidates[j].EdgeID == endpoint.EdgeID {
				v6Candidates[j].IP = v6[i]
			}
		}
	}
	src.Policy.DNSAnswerRules = nil
	src.RuntimeSnapshot.DNSSelections = nil
	for _, host := range []string{record.Hostname, alias} {
		for _, family := range []string{"A", "AAAA"} {
			r, s := rule, selection
			r.Hostname, r.Type, s.Hostname, s.Type = host, family, host, family
			if family == "AAAA" {
				s.Candidates = v6Candidates
			}
			src.Policy.DNSAnswerRules = append(src.Policy.DNSAnswerRules, r)
			src.RuntimeSnapshot.DNSSelections = append(src.RuntimeSnapshot.DNSSelections, s)
		}
	}
	src.Intent.Generation = "app-version-intent"
	src.Policy.TrafficConstraints = []pc.TrafficPolicyConstraint{{
		ID: "app-traffic", TenantID: record.TenantID, AppID: record.AppID,
		Mode: model.AppTrafficModeCanary, StableReleaseID: "stable", CandidateReleaseID: "candidate",
		StableWeight: 95, CandidateWeight: 5,
	}}
	for _, id := range []string{"stable", "candidate"} {
		src.RuntimeSnapshot.Releases = append(src.RuntimeSnapshot.Releases, pc.ReleaseObservation{
			ID: id, AppID: record.AppID, TenantID: record.TenantID, Status: model.EdgeRouteStatusActive,
			ObservedAt: *src.RuntimeSnapshot.CapturedAt, UpstreamURL: "http://" + id + ":8080",
		})
	}
	compile := func(gen string, fence int64, weight int) pc.DNSArtifactPayload {
		t.Helper()
		src.Policy.Generation = gen
		src.Policy.TrafficConstraints[0].StableWeight, src.Policy.TrafficConstraints[0].CandidateWeight = 100-weight, weight
		src.Intent, src.Policy = pc.NormalizePlatformIntent(src.Intent), pc.NormalizePolicySnapshot(src.Policy)
		src.RuntimeSnapshot.IntentGeneration, src.RuntimeSnapshot.PolicyGeneration = src.Intent.Generation, gen
		c, err := pc.Compile(src)
		if err != nil {
			t.Fatal(err)
		}
		source := *req.PreviousTrafficPublication
		source.Route = celldns.Sign(t, c.RouteArtifact, gen+"-route", fence)
		source.TLS = celldns.Sign(t, c.TLSArtifact, gen+"-tls", fence)
		source.DNS = celldns.Sign(t, c.DNSArtifact, gen+"-dns", fence)
		parent := pc.BuildReleaseSetArtifact(c.ReleaseSet, []string{source.Route.ID, source.DNS.ID, source.TLS.ID}, src.CreatedAt)
		parent.Metadata[platformproducer.PolicyReleaseMetadata] = source.ProducerPolicy.ReleaseID
		source.Parent = celldns.Sign(t, parent, gen+"-parent", fence)
		source.Reference = pc.PreviousTrafficPublicationReference{
			ReleaseSetID: source.Parent.ID, ReleaseSetDigest: source.Parent.ContentHash, ReleaseID: gen + "-full", FencingToken: fence,
			RouteArtifactID: source.Route.ID, RouteArtifactDigest: source.Route.ContentHash,
			TLSArtifactID: source.TLS.ID, TLSArtifactDigest: source.TLS.ContentHash,
			DNSArtifactID: source.DNS.ID, DNSArtifactDigest: source.DNS.ContentHash,
		}
		projected, err := platformproducer.ComposeDNSProjection(p, source, src.Intent, src.Policy, c.InputSnapshot)
		if err != nil {
			t.Fatal(err)
		}
		cell := celldns.Compile(t, projected)
		if err := platformproducer.ValidateDNSProducerOutput(p, cell.DNSArtifact); err != nil {
			t.Fatal(err)
		}
		payload, err := pc.DecodeDNSArtifact(cell.DNSArtifact)
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}
	before, after := compile("before", 2, 5), compile("after", 3, 25)
	if !reflect.DeepEqual(before.Records, after.Records) || !reflect.DeepEqual(before.QueryViews, after.QueryViews) {
		t.Fatal("a weight change changed DNS records, TTLs or selection")
	}
	old := map[string]pc.DNSReadinessProbe{}
	key := func(p pc.DNSReadinessProbe) string {
		return p.EdgeID + "\x00" + p.Address + "\x00" + p.Hostname + "\x00" + p.Path
	}
	for _, p := range before.ReadinessPlan.Probes {
		old[key(p)] = p
	}
	newIDs := map[string]bool{}
	for _, p := range after.ReadinessPlan.Probes {
		prev, ok := old[key(p)]
		if !ok || prev.ID == p.ID || prev.RouteDigest == p.RouteDigest ||
			p.PreviousAuthority == nil || prev.PreviousAuthority == nil ||
			prev.PreviousAuthority.PublicationDigest == p.PreviousAuthority.PublicationDigest ||
			prev.PreviousAuthority.RouteDigest == p.PreviousAuthority.RouteDigest {
			t.Fatalf("Cell did not rebind the exact old and new route requirements: %+v", p)
		}
		newIDs[p.ID] = true
	}
	for _, hostname := range []string{record.Hostname, alias} {
		idx := slices.IndexFunc(after.ReadinessPlan.Records, func(r pc.DNSReadinessRecord) bool { return r.Hostname == hostname })
		if idx < 0 {
			t.Fatalf("missing route dependency for %s", hostname)
		}
		r := after.ReadinessPlan.Records[idx]
		families := map[string]bool{}
		for _, target := range r.Targets {
			families[target.Family] = true
			for _, id := range target.ProbeIDs {
				if !newIDs[id] {
					t.Fatalf("%s %s references an obsolete requirement", hostname, target.Family)
				}
			}
		}
		if !r.RequireDualStack || !families["A"] || !families["AAAA"] {
			t.Fatalf("%s lost dual-stack requirements: %+v", hostname, r)
		}
	}
}
