package api

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
)

func TestPassiveASNServingRequiresEveryCurrentAuthority(t *testing.T) {
	a := model.PlatformConsumerAssignment{ArtifactID: "dns-1", ContentHash: "digest-1", ReleaseSetID: "release-1", FencingToken: 3}
	release := dnsserver.DNSDecisionPublication{ArtifactID: a.ArtifactID, Digest: a.ContentHash, ReleaseSetID: a.ReleaseSetID,
		FencingToken: a.FencingToken, ReleaseChannel: model.PlatformArtifactReleaseChannelFull}
	policies := []platformconfig.DNSClientPolicy{{NodeID: "node-a"}, {NodeID: "node-b"}}
	claims := platformcontrol.PlatformComponentIdentityClaims{NodeID: "node-a", Component: model.PlatformConsumerComponentDNSServer, ScopeKey: "global",
		CredentialID: "kubernetes:system:dns-a:pod", ArtifactKinds: []string{model.PlatformArtifactKindDNSAnswerBundle}}
	proof := passiveASNDNSProof{Process: "process", PodUID: "pod", ScopeKey: claims.ScopeKey, Publication: release, WireVerified: true}
	proofs := map[string]passiveASNDNSProof{"node-a": proof}
	if passiveASNServingReady(proofs, policies, a, claims) {
		t.Fatal("one authority activated ranking")
	}
	proofs["node-b"] = passiveASNDNSProof{Process: "restarted", PodUID: "new-pod", ScopeKey: claims.ScopeKey, Publication: release}
	if passiveASNServingReady(proofs, policies, a, claims) {
		t.Fatal("unverified peer activated ranking")
	}
	foreign := proof
	foreign.ScopeKey = "authority-cell:cell-b"
	proofs["node-b"] = foreign
	if passiveASNServingReady(proofs, policies, a, claims) {
		t.Fatal("mixed global and cell backends activated ranking")
	}
	proofs["node-b"] = proof
	if !passiveASNServingReady(proofs, policies, a, claims) {
		t.Fatal("replayed ordinary answers from both sites failed admission before the first classified query")
	}
	incomplete := proof
	incomplete.Publication.ReleaseChannel = ""
	proofs["node-b"] = incomplete
	if passiveASNServingReady(proofs, policies, a, claims) {
		t.Fatal("peer without a full release activated ranking")
	}
	proofs["node-b"] = proof
	replace := claims
	replace.CredentialID = "kubernetes:system:dns-a:new-pod"
	if passiveASNServingReady(proofs, policies, a, replace) {
		t.Fatal("standby inherited positive evidence from the previous public process")
	}
	a.FencingToken++
	if passiveASNServingReady(proofs, policies, a, claims) {
		t.Fatal("previous serving release authorized ranking")
	}
}

func TestPassiveASNDNSProofOnlyPersistsForExactServingIdentity(t *testing.T) {
	current := passiveASNDNSProof{Process: "p", PodUID: "pod", ScopeKey: "global",
		Publication: dnsserver.DNSDecisionPublication{ArtifactID: "a", ReleaseSetID: "r", FencingToken: 1}}
	prior := current
	prior.WireVerified = true
	if got := current.Inherit(prior); !got.WireVerified || got.Verified {
		t.Fatal("lost wire proof after journal turnover or counted it as ASN evidence", got)
	}
	legacy := current
	legacy.Verified = true
	if got := current.Inherit(legacy); !got.WireVerified || !got.Verified {
		t.Fatal("legacy classified proof did not carry its implied wire verification", got)
	}
	for _, mutate := range []func(*passiveASNDNSProof){
		func(p *passiveASNDNSProof) { p.Process = "new-process" },
		func(p *passiveASNDNSProof) { p.PodUID = "new-pod" },
		func(p *passiveASNDNSProof) { p.ScopeKey = "authority-cell:cell-new" },
		func(p *passiveASNDNSProof) { p.Publication.FencingToken++ },
	} {
		replacement := current
		mutate(&replacement)
		if got := replacement.Inherit(legacy); got.WireVerified || got.Verified {
			t.Fatal("changed backend inherited prior serving evidence", got)
		}
	}
}

func TestPassiveASNRequiresExactKubernetesDNSMemberAndUsesItsCohort(t *testing.T) {
	for _, authority := range []string{"", "cell-a"} {
		scope, cohort := "global", "region-a"
		if authority != "" {
			scope, cohort = platformconfig.AuthorityCellScope(authority), authority
		}
		const kind = model.PlatformArtifactKindDNSAnswerBundle
		c := platformcontrol.PlatformComponentIdentityClaims{Component: model.PlatformConsumerComponentDNSServer,
			NodeID: "dns-a", ScopeKey: scope, AuthorityID: authority, CredentialID: "kubernetes:system:dns:pod", ArtifactKinds: []string{kind}}
		member := model.PlatformExpectedConsumer{ConsumerID: c.ConsumerID(), Component: c.Component, NodeID: c.NodeID,
			ScopeKey: scope, AuthorityID: authority, ArtifactKind: kind, Cohort: cohort}
		set := model.PlatformExpectedConsumerSet{ArtifactKind: kind, ScopeKey: scope, Consumers: []model.PlatformExpectedConsumer{member}}
		if got, ok := passiveASNExpectedCohort(set, c); !ok || got != cohort || passiveASNDNSPodUID(c) != "pod" {
			t.Fatalf("exact assigned DNS identity rejected: %s, %v", got, ok)
		}
		for _, mutate := range []func(*platformcontrol.PlatformComponentIdentityClaims){
			func(x *platformcontrol.PlatformComponentIdentityClaims) {
				x.Component = model.PlatformConsumerComponentEdgeWorker
			},
			func(x *platformcontrol.PlatformComponentIdentityClaims) { x.CredentialID = "static:dns" },
			func(x *platformcontrol.PlatformComponentIdentityClaims) { x.ScopeKey = "authority-cell:cell-b" },
			func(x *platformcontrol.PlatformComponentIdentityClaims) { x.ArtifactKinds = nil },
		} {
			foreign := c
			mutate(&foreign)
			if passiveASNDNSPodUID(foreign) != "" {
				t.Fatal("unrelated credential admitted")
			}
		}
		c.NodeID = "dns-foreign"
		if _, ok := passiveASNExpectedCohort(set, c); ok {
			t.Fatal("a different node inherited the DNS assignment")
		}
	}
}

func TestPassiveASNRetainsLatestOriginalComparisonThroughRestart(t *testing.T) {
	ts := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	cmp := edgequality.PassiveASNComparison{
		ASN: 64496, Family: 4, Left: edgequality.PassiveEndpoint{EdgeID: "edge-a"},
		Right: edgequality.PassiveEndpoint{EdgeID: "edge-b"}, ObservedAt: ts, Preferred: "edge-a",
	}
	saved, changed, _ := checkpoint.RetainComparisons(passiveASNCheckpoint{}, "mapping", []edgequality.PassiveASNComparison{cmp})
	if !changed || len(saved.Comparisons) != 1 {
		t.Fatal(saved)
	}
	raw, _ := json.Marshal(saved)
	var restored passiveASNCheckpoint
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	for _, next := range [][]edgequality.PassiveASNComparison{nil, {cmp}} {
		got, changed, _ := checkpoint.RetainComparisons(restored, "mapping", next)
		if changed || got.Comparisons[cmp.Key()].Preferred != "edge-a" {
			t.Fatal("absent or identical samples displaced history", got)
		}
	}
	older := cmp
	older.ObservedAt, older.Preferred = ts.Add(-time.Minute), "edge-b"
	got, changed, _ := checkpoint.RetainComparisons(restored, "mapping", []edgequality.PassiveASNComparison{older})
	if changed || got.Comparisons[cmp.Key()].Preferred != "edge-a" {
		t.Fatal("older observation replaced latest result", got)
	}
	newer := older
	newer.ObservedAt = ts.Add(240 * time.Hour)
	got, changed, _ = checkpoint.RetainComparisons(restored, "mapping", []edgequality.PassiveASNComparison{newer})
	if !changed || !reflect.DeepEqual(got.Comparisons[cmp.Key()], newer) {
		t.Fatal("new valid result did not supersede history", got)
	}
	got, changed, _ = checkpoint.RetainComparisons(restored, "changed-mapping", nil)
	if changed || len(got.Comparisons) != 0 {
		t.Fatal("reused history with incompatible mapping", got)
	}
}

func TestPassiveASNAuthorizedCacheBehavior(t *testing.T) {
	validPolicy := platformconfig.PolicySnapshot{
		DNSQueryPolicy: &platformconfig.DNSQueryPolicy{
			RankingMode:       "active",
			PreferenceMode:    "runtime_locality",
			MinimumTTLSeconds: 5,
			MaximumTTLSeconds: 60,
			OrderedProjection: &platformconfig.DNSOrderedProjection{
				DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}},
				Overrides:    []platformconfig.DNSOrderOverride{},
			},
			DynamicQuality: &platformconfig.DynamicQualityPolicy{
				Mode:                   "all_dynamic",
				Policy:                 edgequality.DefaultDeliveryNetworkPolicy(),
				RefreshQueriesPerCycle: 8,
				RefreshConcurrency:     2,
			},
		},
	}
	validRaw, err := json.Marshal(validPolicy)
	if err != nil {
		t.Fatal(err)
	}
	var validPolicyMap any
	if err := json.Unmarshal(validRaw, &validPolicyMap); err != nil {
		t.Fatal(err)
	}

	validHash := "sha256:test-passive-asn-auth-valid-0001"
	validArtifact := model.PlatformArtifact{
		ContentHash: validHash,
		Content:     map[string]any{"policy": validPolicyMap},
	}
	if !passiveASNAuthorized(validArtifact) {
		t.Fatal("expected valid all_dynamic artifact to be authorized")
	}
	// Repeat call with same ContentHash hits cache without re-decoding content.
	if !passiveASNAuthorized(model.PlatformArtifact{ContentHash: validHash}) {
		t.Fatal("expected cached positive authorization hit for matching ContentHash")
	}

	invalidHash := "sha256:test-passive-asn-auth-invalid-0001"
	invalidArtifact := model.PlatformArtifact{
		ContentHash: invalidHash,
		Content:     map[string]any{"policy": map[string]any{"dns_query_policy": map[string]any{"dynamic_quality": map[string]any{"mode": "shadow"}}}},
	}
	if passiveASNAuthorized(invalidArtifact) {
		t.Fatal("expected non-all_dynamic artifact to be rejected")
	}
	if passiveASNAuthorized(model.PlatformArtifact{ContentHash: invalidHash, Content: map[string]any{"policy": validPolicyMap}}) {
		t.Fatal("expected cached negative authorization hit for matching ContentHash")
	}

	// Empty / whitespace ContentHash must never be cached.
	for _, emptyHash := range []string{"", "   "} {
		if !passiveASNAuthorized(model.PlatformArtifact{ContentHash: emptyHash, Content: map[string]any{"policy": validPolicyMap}}) {
			t.Fatalf("expected uncached valid artifact with hash %q to be authorized", emptyHash)
		}
		if passiveASNAuthorized(model.PlatformArtifact{ContentHash: emptyHash, Content: map[string]any{}}) {
			t.Fatalf("expected uncached invalid artifact with hash %q to be rejected", emptyHash)
		}
	}
}

func TestPassiveASNClientsCacheDeepCloneIsolation(t *testing.T) {
	for _, emptyHash := range []string{"", "   "} {
		storeCachedPassiveASNClients(emptyHash, []platformconfig.DNSClientPolicy{{NodeID: "dns-empty"}})
		if _, ok := lookupCachedPassiveASNClients(emptyHash); ok {
			t.Fatalf("expected empty hash %q not to be cached", emptyHash)
		}
	}

	hash := "sha256:test-passive-asn-clients-clone-0001"
	input := []platformconfig.DNSClientPolicy{
		{
			NodeID: "dns-a",
			Rules: []platformconfig.DNSClientRule{
				{CIDR: "203.0.113.0/24", Country: "us", ASN: "64496", EdgeGroupID: "shared"},
			},
		},
	}
	storeCachedPassiveASNClients(hash, input)

	// Mutating the caller's input after storing must not affect cached value.
	input[0].NodeID = "mutated-input"
	input[0].Rules[0].ASN = "99999"

	got1, ok := lookupCachedPassiveASNClients(hash)
	if !ok || len(got1) != 1 || got1[0].NodeID != "dns-a" || len(got1[0].Rules) != 1 || got1[0].Rules[0].ASN != "64496" {
		t.Fatalf("unexpected first lookup after input mutation: ok=%v got=%+v", ok, got1)
	}

	// Mutating the returned slice and nested Rules must not affect subsequent lookups.
	got1[0].NodeID = "mutated-out"
	got1[0].Rules[0].ASN = "88888"
	got1[0].Rules = append(got1[0].Rules, platformconfig.DNSClientRule{CIDR: "198.51.100.0/24"})

	got2, ok := lookupCachedPassiveASNClients(hash)
	if !ok || len(got2) != 1 || got2[0].NodeID != "dns-a" || len(got2[0].Rules) != 1 || got2[0].Rules[0].ASN != "64496" {
		t.Fatalf("cache leaked caller mutation across lookups: ok=%v got=%+v", ok, got2)
	}
}
