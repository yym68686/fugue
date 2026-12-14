package store

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestDNSAvailabilityTransactionPreservesServingAndRejectsStaleAuthority(t *testing.T) {
	for _, scenario := range []string{"success", "stale_policy", "stale_full", "unverified", "other_constraint", "two_hosts", "wrong_operation"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := physicalDNSReconfigurationFixture(t, "")
			previous, err := platformproducer.Decode(fixture.old)
			mustNoErr(t, err)
			source, err := fixture.s.GetPlatformArtifact(previous.DNSPolicyArtifactID)
			mustNoErr(t, err)
			source.Content["generation"] = "availability-source"
			query := source.Content["dns_query_policy"].(map[string]any)
			routes := []platformconfig.DNSAvailabilityRoute{{Hostname: "app.example.test", Policy: model.DNSAvailabilityPolicy{Version: model.DNSAvailabilityRedundantVersion, MaxAnswers: 2, OrderedEdgeIDs: []string{"edge-a", "edge-b"}, RecoverySuccesses: 3, RecoveryMinSeconds: 60}}}
			if scenario == "two_hosts" {
				other := routes[0]
				other.Hostname = "other.example.test"
				routes = append(routes, other)
			}
			query["availability_routes"] = routes
			if scenario == "other_constraint" {
				query["maximum_ttl_seconds"] = float64(180)
			}
			source = savePhysicalDNSTestArtifact(t, fixture.s, source.ArtifactKind, source.ScopeKey, "availability-source", source.Content)
			next := previous
			next.Generation = "availability-producer"
			next.DNSPolicyArtifactID, next.DNSPolicyDigest = source.ID, source.ContentHash
			fixture.next = savePhysicalDNSTestArtifact(t, fixture.s, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, next.Generation, next)
			fixture.request.ProducerReconfiguration.Operation = "dns_availability"
			switch scenario {
			case "stale_policy":
				fixture.request.ProducerReconfiguration.PreviousPolicy.FencingToken++
			case "stale_full":
				fixture.request.ProducerReconfiguration.ServingFull.FencingToken++
			case "unverified":
				fixture.setBaselineVerification(t, false)
			case "wrong_operation":
				fixture.request.ProducerReconfiguration.Operation = "dynamic_quality"
			}
			fixture.bindKey(t)
			release, err := fixture.release()
			testkit.Requiref(t, (scenario == "success") == (err == nil), "%s: %v", scenario, err)
			if scenario == "success" {
				again, err := fixture.release()
				testkit.Require(t, !(err != nil || again.ID != release.ID), "retry not idempotent", err)
			}
			artifact, _, found, err := fixture.s.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
			want := fixture.old.ID
			if scenario == "success" {
				want = fixture.next.ID
			}
			testkit.Require(t, !(err != nil || !found || artifact.ID != want), "failed transaction changed authority", err)
			lkg, err := fixture.s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
			testkit.Require(t, !(err != nil || !reflect.DeepEqual(lkg, &fixture.lkg)), "configuration overwrote positive LKG", err)
			parent, full, found, err := fixture.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
			testkit.Require(t, !(err != nil || !found || full.ID != fixture.request.ProducerReconfiguration.ServingFull.ReleaseID), "configuration changed serving publication", err)
			if scenario == "success" {
				// Replay the actual activation through the hosted custody gate.
				ref := platformconfig.PreviousTrafficPublicationReference{
					ReleaseSetID: "prior-set", ReleaseID: "prior-release", FencingToken: 1, ReleaseSetDigest: parent.ContentHash,
					RouteArtifactID: "prior-route", RouteArtifactDigest: parent.ContentHash,
					TLSArtifactID: "prior-tls", TLSArtifactDigest: parent.ContentHash,
					DNSArtifactID: "prior-dns", DNSArtifactDigest: parent.ContentHash,
				}
				parent.Metadata[platformconfig.HostedAddressSourceMetadata] = string(testkit.Must(json.Marshal(ref))(t))
				parent.Metadata[platformconfig.HostedAddressReservationsDigestMetadata] = parent.ContentHash
				read := dnsRouteSourceReader{artifact: fixture.s.GetPlatformArtifact, release: fixture.s.GetPlatformArtifactRelease}
				mustNoErr(t, validateHostedFleetHandoff(read, release.ID, parent, full, *lkg, fixture.s.platformArtifactSigningKeyring(), nil))
			}
		})
	}
}
