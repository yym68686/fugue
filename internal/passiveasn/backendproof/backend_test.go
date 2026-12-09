package backendproof

import (
	"slices"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestFrontEvidenceBindsTheVerifiedPodAndFiltersAddressFamilies(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)
	node := model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a"}
	front := edgequality.PassiveFrontIdentity{
		Backend: model.EdgeClientNetworkBackend{PodUID: "pod-a"}, ProcessStartedAt: now.Add(-time.Minute), IPv4: "192.0.2.1",
	}
	rtt := 20.0
	v4 := model.EdgeClientNetworkSample{ConnectionID: "v4", Slot: "a", Scope: "tcp_peer:192.0.2.0/24",
		StartedAt: now.Add(-10 * time.Second), ObservedAt: now, TCPInfoAvailable: true, RTTMS: &rtt}
	v6 := v4
	v6.ConnectionID, v6.Scope = "v6", "tcp_peer:2001:db8:aa::/48"
	batch := frontnetwork.PassiveBatch{Schema: frontnetwork.PassiveSchema, EdgeID: node.ID, GroupID: node.EdgeGroupID,
		Samples: []model.EdgeClientNetworkSample{v4, v6}}
	first, status := BindFrontBatch(batch, node, &front, now)
	testkit.Requiref(t, !(status != "ready" || len(first) != 1 || first[0].ClientNetwork.ConnectionID != v4.ConnectionID ||
		*first[0].ClientNetwork.Backend != front.Backend || batch.Samples[0].Backend != nil), "valid v4 sample was not independently bound: %s, count %d", status, len(first))
	replay, _ := BindFrontBatch(batch, node, &front, now)
	other := front
	other.Backend.PodUID = "pod-b"
	replacement, _ := BindFrontBatch(batch, node, &other, now)
	testkit.Require(t, !(len(replay) != 1 || replay[0].ID != first[0].ID || len(replacement) != 1 || replacement[0].ID == first[0].ID), "stable sample key must deduplicate only within the same verified Pod")
}

func TestFrontEvidenceRejectsAnEntireInvalidBatch(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)
	node := model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a"}
	identity := edgequality.PassiveFrontIdentity{Backend: model.EdgeClientNetworkBackend{PodUID: "pod-a"},
		ProcessStartedAt: now.Add(-time.Minute), IPv4: "192.0.2.1"}
	rtt := 20.0
	sample := model.EdgeClientNetworkSample{ConnectionID: "one", Slot: "a", Scope: "tcp_peer:192.0.2.0/24",
		StartedAt: now.Add(-time.Second), ObservedAt: now, TCPInfoAvailable: true, RTTMS: &rtt}
	for _, tc := range []struct {
		name, want string
		change     func(*frontnetwork.PassiveBatch, *edgequality.PassiveFrontIdentity)
	}{
		{"unverified backend", "batch_identity", func(_ *frontnetwork.PassiveBatch, id *edgequality.PassiveFrontIdentity) {
			id.Backend.PodUID = ""
		}},
		{"wrong edge group", "batch_identity", func(b *frontnetwork.PassiveBatch, _ *edgequality.PassiveFrontIdentity) {
			b.GroupID = "group-b"
		}},
		{"duplicate connection", "batch_sample", func(b *frontnetwork.PassiveBatch, _ *edgequality.PassiveFrontIdentity) {
			b.Samples = append(b.Samples, b.Samples[0])
		}},
		{"previous process", "batch_sample", func(b *frontnetwork.PassiveBatch, id *edgequality.PassiveFrontIdentity) {
			b.Samples[0].StartedAt = id.ProcessStartedAt.Add(-time.Second)
		}},
		{"caller asserted identity", "batch_sample", func(b *frontnetwork.PassiveBatch, id *edgequality.PassiveFrontIdentity) {
			b.Samples[0].Backend = &id.Backend
		}},
		{"oversized prefix reservoir", "batch_limit", func(b *frontnetwork.PassiveBatch, _ *edgequality.PassiveFrontIdentity) {
			for i := range frontnetwork.PassivePrefixLimit {
				next := b.Samples[0]
				next.ConnectionID += string(rune('a' + i))
				b.Samples = append(b.Samples, next)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := frontnetwork.PassiveBatch{Schema: frontnetwork.PassiveSchema, EdgeID: node.ID, GroupID: node.EdgeGroupID,
				Samples: slices.Clone([]model.EdgeClientNetworkSample{sample})}
			id := identity
			tc.change(&b, &id)
			if samples, status := BindFrontBatch(b, node, &id, now); status != tc.want || samples != nil {
				t.Fatalf("invalid batch did not fail atomically: %s, count %d", status, len(samples))
			}
		})
	}
}

func TestDNSProofDoesNotTreatLoadedStateAsWireEvidence(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 15, 0, 0, time.UTC)
	loaded := dnsserver.DNSDecisionPublication{ArtifactID: "candidate", Digest: "digest", ReleaseSetID: "release",
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull}
	snapshot := dnsserver.DNSDecisionSnapshot{ProcessID: "dns-process",
		Publication: dnsserver.DNSDecisionPublicationState{Loaded: &loaded},
		Receipts:    []dnsserver.DNSDecisionReceipt{{ProcessID: "dns-process", ObservedAt: now, AnswerPublication: &loaded}}}
	got := ObserveDNS(snapshot, "uid-fixture", "global", now, now)
	testkit.Require(t, !(got.Proof.Process != "dns-process" || got.Proof.PodUID != "uid-fixture" || got.Proof.ScopeKey != "global" ||
		got.Proof.Publication != loaded || got.Proof.WireVerified || got.Proof.Verified ||
		got.Answers != 0 || got.ECS != 0 || got.ASNHints != 0), "loaded release and an unverified receipt are not wire evidence")
	snapshot.Publication.ServingLKG = true
	got = ObserveDNS(snapshot, "uid-fixture", "global", now, now)
	testkit.Require(t, got.Proof.Publication.ArtifactID == "", "LKG fallback must not be represented as the active release")
}
