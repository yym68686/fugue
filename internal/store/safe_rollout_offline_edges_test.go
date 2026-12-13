package store

import (
	"fmt"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"net"
	"testing"
)

func TestOfflineMembershipMatchesEitherIdentityOrAddress(t *testing.T) {
	holds := []platformproducer.OfflineEdge{{EdgeID: "held", PublicIPv4: "192.0.2.1"}, {EdgeID: "other", PublicIPv4: "192.0.2.2"}}
	for _, tc := range []struct {
		id, addr string
		want     bool
	}{
		{"held", "192.0.2.3", true}, {"live", "192.0.2.2:443", true}, {"live", "192.0.2.1", true},
		{"live", "192.0.2.10:443", false}, {"live", "[2001:db8::1]:443", false}, {"live", "192.0.2.1:1:2", false},
	} {
		p := platformconfig.DNSReadinessProbe{EdgeID: tc.id, Address: tc.addr}
		target := platformconfig.DNSReadinessTarget{EdgeID: tc.id, Address: tc.addr}
		for _, plan := range []platformconfig.DNSReadinessPlan{{Probes: []platformconfig.DNSReadinessProbe{p}}, {Records: []platformconfig.DNSReadinessRecord{{Targets: []platformconfig.DNSReadinessTarget{target}}}}} {
			if targetsOfflineEdge(&plan, holds) != tc.want || targetsOfflineEdge(&plan, nil) {
				t.Fatalf("wrong exclusion for %+v", tc)
			}
		}
	}
}

func BenchmarkOfflineDNSMembership(b *testing.B) {
	holds := make([]platformproducer.OfflineEdge, 500)
	plan := &platformconfig.DNSReadinessPlan{}
	for i := range holds {
		holds[i] = platformproducer.OfflineEdge{EdgeID: fmt.Sprintf("offline-%d", i), PublicIPv4: fmt.Sprintf("192.0.%d.%d", i/250, i%250+1)}
		plan.Probes = append(plan.Probes, platformconfig.DNSReadinessProbe{EdgeID: fmt.Sprintf("live-%d", i), Address: "198.51.100.1:443"})
	}
	b.Run("scan", func(b *testing.B) {
		for b.Loop() {
			for _, h := range holds {
				for _, p := range plan.Probes {
					host, _, _ := net.SplitHostPort(p.Address)
					if p.EdgeID == h.EdgeID || p.Address == h.PublicIPv4 || host == h.PublicIPv4 {
						b.Fatal(h.EdgeID)
					}
				}
			}
		}
	})
	b.Run("index", func(b *testing.B) {
		for b.Loop() {
			if targetsOfflineEdge(plan, holds) {
				b.Fatal("unexpected exclusion")
			}
		}
	})
}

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
