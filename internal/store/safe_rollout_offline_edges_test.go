package store

import (
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"testing"
)

func TestRecoveryRequiresBoundVerifiedDNSMembership(t *testing.T) {
	intent := model.EdgeDNSAdmissionIntent{InputArtifactID: "policy", InputDigest: "digest", ProducerReleaseID: "release"}
	parent := model.PlatformArtifact{}
	if recoveryPolicyMatches(parent, intent) {
		t.Fatal("inventory fallback authorized recovery")
	}
	parent.Metadata = map[string]string{platformproducer.DNSPolicyIDMetadata: "policy", platformproducer.DNSPolicyDigestMetadata: "digest", platformproducer.PolicyReleaseMetadata: "release", platformproducer.OfflineRecoveryMetadata: "pinned"}
	if !recoveryPolicyMatches(parent, intent) {
		t.Fatal("matching policy not recognized")
	}
	for key, value := range parent.Metadata {
		delete(parent.Metadata, key)
		if recoveryPolicyMatches(parent, intent) {
			t.Fatalf("missing %s accepted", key)
		}
		parent.Metadata[key] = value
	}
	node := model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "192.0.2.1"}
	target := platformconfig.DNSReadinessTarget{EdgeID: node.ID, EdgeGroupID: node.EdgeGroupID, Address: node.PublicIPv4, ProbeIDs: []string{"probe"}}
	probe := platformconfig.DNSReadinessProbe{ID: "probe", EdgeID: node.ID, EdgeGroupID: node.EdgeGroupID, Address: "192.0.2.1"}
	plan := &platformconfig.DNSReadinessPlan{Probes: []platformconfig.DNSReadinessProbe{probe}, Records: []platformconfig.DNSReadinessRecord{{Targets: []platformconfig.DNSReadinessTarget{target}}}}
	if !recoveryTargetPresent(plan, node) {
		t.Fatal("matching live candidate rejected")
	}
	for _, bad := range []model.EdgeNode{{ID: "edge-b", EdgeGroupID: node.EdgeGroupID, PublicIPv4: node.PublicIPv4}, {ID: node.ID, EdgeGroupID: "other", PublicIPv4: node.PublicIPv4}, {ID: node.ID, EdgeGroupID: node.EdgeGroupID, PublicIPv4: "192.0.2.2"}} {
		if recoveryTargetPresent(plan, bad) {
			t.Fatal("unrelated candidate admitted")
		}
	}
	plan.Probes[0].Address = "192.0.2.2"
	if recoveryTargetPresent(plan, node) {
		t.Fatal("different probe endpoint admitted")
	}
	plan.Probes[0].Address = node.PublicIPv4
	plan.Probes[0].ID = "unrelated"
	if recoveryTargetPresent(plan, node) {
		t.Fatal("unlinked probe admitted")
	}
}
