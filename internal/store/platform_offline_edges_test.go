package store

import (
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestOfflineConfigurationIsFencedAndPreservesServingLKG(t *testing.T) {
	for _, scenario := range []string{"success", "stale_full", "constraint_changed", "static_changed", "frozen", "two_holds", "invalid_date"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := physicalDNSReconfigurationFixture(t)
			previous, err := platformproducer.Decode(fixture.old)
			mustNoErr(t, err)
			source, err := fixture.s.GetPlatformArtifact(previous.DNSPolicyArtifactID)
			mustNoErr(t, err)
			holds := []platformproducer.OfflineEdge{{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8", Reason: "quota_exhausted", ExpectedRecoveryDate: "2020-01-01"}}
			if scenario == "two_holds" {
				holds = append(holds, platformproducer.OfflineEdge{EdgeID: "edge-b", EdgeGroupID: "edge-group-a", PublicIPv4: "9.9.9.9", Reason: "maintenance"})
			}
			if scenario == "invalid_date" {
				holds[0].ExpectedRecoveryDate = "yesterday"
			}
			source.Content["generation"], source.Content["offline_edges"] = "dns-offline", holds
			if scenario == "constraint_changed" {
				source.Content["minimum_healthy_edges"] = 2
			}
			source = savePhysicalDNSTestArtifact(t, fixture.s, source.ArtifactKind, source.ScopeKey, "dns-offline", source.Content)
			next := previous
			next.Generation = "producer-offline"
			next.DNSPolicyArtifactID, next.DNSPolicyDigest = source.ID, source.ContentHash
			if scenario == "static_changed" {
				next.StaticIntentArtifactID = "foreign"
			}
			fixture.next = savePhysicalDNSTestArtifact(t, fixture.s, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, next.Generation, next)
			fixture.request.ProducerReconfiguration.Operation = "edge_offline"
			if scenario == "stale_full" {
				fixture.request.ProducerReconfiguration.ServingFull.FencingToken++
			}
			if scenario == "frozen" {
				fixture.freeze(t, "global")
			}
			fixture.bindKey(t)
			_, _, _, _, err = fixture.s.ReleasePlatformArtifact(fixture.next.ID, fixture.request, testPlatformPrincipal())
			testkit.Require(t, (err == nil) == (scenario == "success"), "unexpected offline transition", scenario, err)
			lkg, err := fixture.s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
			testkit.Require(t, !(err != nil || !reflect.DeepEqual(lkg, &fixture.lkg)), "configuration changed positive LKG", err)
			_, full, found, err := fixture.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
			testkit.Require(t, !(err != nil || !found || full.ID != fixture.request.ProducerReconfiguration.ServingFull.ReleaseID), "configuration changed serving full", err)
		})
	}
}

func TestMaintenanceRecoveryRequiresExactUnservedRemoval(t *testing.T) {
	for _, scenario := range []string{"restored", "other IP", "other reason", "quota instead", "wrong operation", "stale LKG", "competing producer", "frozen lane", "changed producer", "different fence"} {
		t.Run(scenario, func(t *testing.T) {
			hold := platformproducer.OfflineEdge{EdgeID: "edge-b", EdgeGroupID: "edge-group-a", PublicIPv4: "9.9.9.9", Reason: "maintenance"}
			if scenario == "quota instead" {
				hold.Reason = "quota_exhausted"
			}
			f := physicalDNSFixtureWithInput(t, nil, []platformproducer.OfflineEdge{hold})
			original := testkit.Must(platformproducer.Decode(f.old))(t)
			source := testkit.Must(f.s.GetPlatformArtifact(original.DNSPolicyArtifactID))(t)
			proposal := func(generation string) model.PlatformArtifact {
				source.Content["generation"] = generation
				dns := savePhysicalDNSTestArtifact(t, f.s, source.ArtifactKind, source.ScopeKey, generation, source.Content)
				policy := original
				policy.DNSPolicyArtifactID, policy.DNSPolicyDigest = dns.ID, dns.ContentHash
				policy.Generation = "producer-" + generation
				if generation == "restore" && scenario == "changed producer" {
					policy.IntervalSeconds++
				}
				return savePhysicalDNSTestArtifact(t, f.s, f.old.ArtifactKind, f.old.ScopeKey, policy.Generation, policy)
			}
			delete(source.Content, "offline_edges")
			f.next = proposal("removed")
			guard := f.request.ProducerReconfiguration
			guard.Operation = "edge_offline"
			f.bindKey(t)
			_, removed, _, _, err := f.s.ReleasePlatformArtifact(f.next.ID, f.request, testPlatformPrincipal())
			if scenario == "quota instead" {
				if err == nil {
					t.Fatal("maintenance removal silently lifted a quota hold")
				}
				return
			}
			mustNoErr(t, err)
			guard.PreviousPolicy = publicationPin(f.next, removed)
			guard.Operation = maintenanceRecovery
			switch scenario {
			case "other IP":
				hold.PublicIPv4 = "1.1.1.1"
			case "other reason":
				hold.Reason = "network_unavailable"
			case "wrong operation":
				guard.Operation = "edge_offline"
			case "stale LKG":
				guard.VerificationEvidenceHash = "sha256:" + strings.Repeat("b", 64)
			case "different fence":
				guard.PreviousPolicy.FencingToken++
			case "competing producer":
				other := proposal("competing")
				_, _, _, _, err = f.s.ReleasePlatformArtifact(other.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, testPlatformPrincipal())
				mustNoErr(t, err)
			case "frozen lane":
				f.freeze(t, "global")
			}
			source.Content["offline_edges"] = []platformproducer.OfflineEdge{hold}
			f.next = proposal("restore")
			f.bindKey(t)
			_, next, _, _, err := f.s.ReleasePlatformArtifact(f.next.ID, f.request, testPlatformPrincipal())
			if scenario != "restored" {
				if err == nil {
					t.Fatal("unverified maintenance recovery advanced the producer")
				}
				return
			}
			mustNoErr(t, err)
			if next.FencingToken != removed.FencingToken+1 {
				t.Fatal("producer fence did not advance once")
			}
			baseline, full, found, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
			if err != nil || !found || publicationPin(baseline, full) != guard.ServingFull {
				t.Fatal("recovery replaced serving traffic", err)
			}
			lkg := testkit.Must(f.s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global"))(t)
			if !reflect.DeepEqual(lkg, &f.lkg) {
				t.Fatal("recovery changed last known good evidence")
			}
			_, retry, _, _, err := f.s.ReleasePlatformArtifact(f.next.ID, f.request, testPlatformPrincipal())
			if err != nil || retry.ID != next.ID {
				t.Fatal("idempotent activation lost exact predecessor", err)
			}
			// Read both transitions through the same transaction used by
			// hosted address inheritance, including the locked input projection.
			ctx := t.Context()
			tx := testkit.Must(f.s.db.BeginTx(ctx, nil))(t)
			defer tx.Rollback()
			read := pgDNSRouteSourceReader(ctx, tx)
			pending := testkit.Must(read.releaseAtFence(next.LaneKey, next.FencingToken-1))(t)
			keys := f.s.platformArtifactSigningKeyring()
			mustNoErr(t, validateHostedFleetHandoff(read, next.ID, baseline, full, *lkg, keys, nil))
			policy := testkit.Must(platformproducer.Decode(f.next))(t)
			state := &storeProjection{
				PlatformArtifacts:        []model.PlatformArtifact{baseline, f.next},
				PlatformArtifactReleases: []model.PlatformArtifactRelease{full, next},
			}
			dnsID := testkit.Must(releaseSetMemberID(baseline, model.PlatformArtifactKindDNSAnswerBundle))(t)
			for _, id := range []string{policy.StaticIntentArtifactID, policy.DNSPolicyArtifactID, dnsID} {
				state.PlatformArtifacts = append(state.PlatformArtifacts, testkit.Must(read.artifact(id))(t))
			}
			mustNoErr(t, pgLoadHostedFleetHandoff(ctx, tx, state, baseline.ID, next))
			locked := stateDNSRouteSourceReader(state)
			mustNoErr(t, validateHostedFleetHandoff(locked, next.ID, baseline, full, *lkg, keys, &baseline))
			state.PlatformArtifactReleases = state.PlatformArtifactReleases[:len(state.PlatformArtifactReleases)-1]
			if validateHostedFleetHandoff(locked, next.ID, baseline, full, *lkg, keys, &baseline) == nil {
				t.Fatal("handoff accepted a missing intermediate fence")
			}
			pending.IdempotencyKey = "unrelated"
			if validateMaintenanceRecovery(read, baseline, full, pending, f.next, lkg.VerificationEvidenceHash, next.IdempotencyKey, keys, nil) == nil {
				t.Fatal("prior activation key mismatch accepted")
			}
		})
	}
}

func TestMaintenanceRecoveryRejectsEvenFailedInterveningGray(t *testing.T) {
	policy := platformproducer.Policy{TargetScope: "global"}
	lane := platformsafety.ReleaseLaneKey(model.PlatformArtifactKindReleaseSet, policy.TargetScope, "gray")
	full := model.PlatformArtifactRelease{ReleasedAt: time.Now().UTC()}
	gray := model.PlatformArtifactRelease{ID: "gray", ReleasedAt: full.ReleasedAt.Add(time.Second), Status: model.PlatformArtifactReleaseStatusActive, VerificationState: model.PlatformArtifactVerificationStateFailed, FencingToken: 2}
	state := &storeProjection{
		PlatformReleaseLanes:     []model.PlatformReleaseLane{{LaneKey: lane, FencingToken: gray.FencingToken, ActiveReleaseID: gray.ID}},
		PlatformArtifactReleases: []model.PlatformArtifactRelease{gray},
	}
	if validatePhysicalDNSGrayBaseline(state, policy, full, maintenanceRecovery) == nil {
		t.Fatal("an intervening gray cannot be treated as an unserved policy")
	}
	mustNoErr(t, validatePhysicalDNSGrayBaseline(state, policy, full, "edge_offline"))
}

// DNS publication requires both the authorized endpoint set and the
// independent selection observation used to construct the signed query view.
func addServingDNSSelection(request *platformconfig.CompileRequest, now time.Time) {
	route := &request.Intent.Routes[0]
	route.AppID, route.TenantID, route.RoutePolicy = "app-a", "tenant-a", model.EdgeRoutePolicyEnabled
	request.Intent.DNS = []platformconfig.DNSIntent{{
		Hostname: route.Hostname, AppID: route.AppID, TenantID: route.TenantID, Type: "FUGUE_APP", Values: []string{route.AppID}, TTL: 60,
		Application: &platformconfig.DNSApplicationIntent{IPv4Policy: "auto", IPv6Policy: "ipv4_only", TTLPolicy: "record", FallbackPolicy: "fail_closed"},
	}}
	dns := request.Intent.DNSConsumers[0]
	target := platformconfig.DNSSelectionCandidate{IP: "8.8.4.4", EdgeID: "edge-a", EdgeGroupID: dns.EdgeGroupID, Country: "aa", Region: "region-a", Weight: 100, Score: 100}
	request.Policy.DNSAnswerRules = []platformconfig.DNSAnswerRule{{
		NodeID: dns.NodeID, Hostname: route.Hostname, Type: "A", SelectionMode: "latency_aware",
		PreferredEdgeGroups: []string{target.EdgeGroupID}, TTLSeconds: 60,
	}}
	request.RuntimeSnapshot.DNSEdgeEndpoints = []platformconfig.DNSEdgeEndpoint{{EdgeID: target.EdgeID, EdgeGroupID: target.EdgeGroupID, ObservedAt: now, A: []string{target.IP}}}
	request.RuntimeSnapshot.DNSSelections = []platformconfig.DNSSelectionObservation{{
		NodeID: dns.NodeID, Hostname: route.Hostname, Type: "A", SourceGeneration: "origin", SourceDigest: "sha256:" + strings.Repeat("a", 64), ObservedAt: now,
		SelectedEdgeGroupID: target.EdgeGroupID, RankingVersion: "rank-v1", RankingScope: "global", Candidates: []platformconfig.DNSSelectionCandidate{target},
	}}
}
