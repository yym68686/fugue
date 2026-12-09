package dnsroutesource

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
)

func TestPublicationProjectionReuseReappliesCurrentSelectionAndOwnsResults(t *testing.T) {
	req, policies, activations := celldns.SourceAuthorizedRequest(t, true)
	dns := celldns.Compile(t, req).DNSArtifact
	now := time.Now().UTC()
	snapshot := celldns.SourceSnapshot(t, req, dns, policies, activations, now)
	testkit.NoErr(t, VerifySnapshot(snapshot, dns, celldns.Keys(), now))
	var cache publicationProjectionCache
	first, err := buildVerified(dns, snapshot, &cache)
	want, ordinaryErr := buildVerified(dns, snapshot)
	testkit.Require(t, !(err != nil || ordinaryErr != nil || !reflect.DeepEqual(first, want) || cache.misses == 0), "initial pure publication cache differs", err, ordinaryErr)
	misses := cache.misses
	// A fresh lane version changes SelectionDigest but no publication's pure
	// route/cell plan. Two distinct compilers can share this preparation.
	snapshot.Scopes[0].Lanes[0].Version++
	snapshot.SelectionDigest, _ = SelectionDigest(snapshot)
	testkit.NoErr(t, VerifySnapshot(snapshot, dns, celldns.Keys(), now))
	got, err := buildVerified(dns, snapshot, &cache)
	want, ordinaryErr = buildVerified(dns, snapshot)
	testkit.Require(t, !(err != nil || ordinaryErr != nil || !reflect.DeepEqual(got, want) || cache.misses != misses || cache.hits == 0), "lane-only change rebuilt immutable publications", err, ordinaryErr)
	for _, entry := range cache.entries {
		copy := cloneReadinessPlan(entry.plan)
		for i := range copy.Probes {
			copy.Probes[i].RouteDigest = "caller mutation"
		}
	}
	for _, binding := range got.Bindings {
		binding.ReleaseID = "caller mutation"
	}
	for i := range got.records {
		for j := range got.records[i].Targets {
			got.records[i].Targets[j].ProbeIDs[0] = "caller mutation"
		}
	}
	again, err := buildVerified(dns, snapshot, &cache)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(again, want)), "caller changed shared pure projection", err)
	// Bound a stream of distinct bindings without retaining any source bodies.
	pub := snapshot.Scopes[0].Publications[0]
	var payload struct {
		Source platformconfig.CellDNSPlanSource `json:"cell_dns_source"`
		Policy platformconfig.PolicySnapshot    `json:"policy"`
	}
	raw, _ := json.Marshal(dns.Content)
	testkit.NoErr(t, json.Unmarshal(raw, &payload))
	cell := payload.Source.Intent.EdgeTopology.Cells[0].ID
	for i := range 70 {
		pub.Release.FencingToken += int64(i + 1)
		if _, _, err := cache.buildVerified(dns, payload.Source, payload.Policy, pub, cell); err != nil {
			t.Fatal(err)
		}
	}
	testkit.Require(t, !(len(cache.entries) > 64 || len(cache.order) > 64 || cache.bytes > 8<<20), "publication cache exceeded retention budget")
}

func TestPublicationProjectionHitStillAppliesFreshHardRestrictions(t *testing.T) {
	req, policies, activations := celldns.SourceAuthorizedRequest(t, false)
	dns := celldns.Compile(t, req).DNSArtifact
	now := time.Now().UTC()
	snapshot := celldns.SourceSnapshot(t, req, dns, policies, activations, now)
	testkit.NoErr(t, VerifySnapshot(snapshot, dns, celldns.Keys(), now))
	var payload struct {
		Source platformconfig.CellDNSPlanSource `json:"cell_dns_source"`
		Policy platformconfig.PolicySnapshot    `json:"policy"`
	}
	raw, _ := json.Marshal(dns.Content)
	testkit.NoErr(t, json.Unmarshal(raw, &payload))
	pub := snapshot.Scopes[0].Publications[0]
	cell := payload.Source.Intent.EdgeTopology.Cells[0].ID
	var cache publicationProjectionCache
	base, _, err := cache.buildVerified(dns, payload.Source, payload.Policy, pub, cell)
	testkit.Require(t, !(err != nil || len(base.Records) == 0 || len(base.Records[0].Targets) == 0), "positive source fixture missing", err)
	// A selected publication can tighten policy while an older positive source
	// keeps the same cache identity. The cached base never owns this verdict.
	var current model.PlatformDNSRouteSourcePublication
	raw, _ = json.Marshal(pub)
	testkit.NoErr(t, json.Unmarshal(raw, &current))
	var policy platformconfig.PolicySnapshot
	raw, _ = json.Marshal(current.Route.Content["policy"])
	testkit.NoErr(t, json.Unmarshal(raw, &policy))
	policy.RouteConstraints = []platformconfig.RoutePolicyConstraint{{ID: "constraint", Hostname: "app.example.test", TenantID: "tenant-a", AppID: "app-a", Enabled: true, RoutePolicy: "direct", ExcludedEdgeIDs: []string{base.Records[0].Targets[0].EdgeID}}}
	current.Route.Content["policy"] = policy
	fresh, err := platformconfig.PrepareDNSRuntimeSourceRestrictions(payload.Source, []model.PlatformDNSRouteSourcePublication{current})
	testkit.NoErr(t, err)
	plan, _, err := cache.buildVerified(dns, payload.Source, payload.Policy, pub, cell)
	testkit.Require(t, !(err != nil || cache.hits != 1), "immutable publication was not reused", err)
	if err := fresh.Restrict(plan, pub); err != nil || len(plan.Records[0].Targets) != 0 || len(plan.Probes) != 0 {
		t.Fatal("cache bypassed fresh exclusion", err)
	}
	again, _, err := cache.buildVerified(dns, payload.Source, payload.Policy, pub, cell)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(again, base)), "fresh restriction mutated the shared base", err)
}

func TestCloneReadinessPlanOwnsStaticAndPreviousProbePointers(t *testing.T) {
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{{StaticEdge: &platformconfig.StaticEdgeDNSProbe{StatusCode: 200}, PreviousAuthority: &platformconfig.DNSPreviousAuthority{RouteDigest: "original"}}}}
	copy := cloneReadinessPlan(plan)
	copy.Probes[0].StaticEdge.StatusCode = 503
	copy.Probes[0].PreviousAuthority.RouteDigest = "changed"
	testkit.Require(t, !(plan.Probes[0].StaticEdge.StatusCode != 200 || plan.Probes[0].PreviousAuthority.RouteDigest != "original"), "pure probe pointers escaped to mutable caller")
}
