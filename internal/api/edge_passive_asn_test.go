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
