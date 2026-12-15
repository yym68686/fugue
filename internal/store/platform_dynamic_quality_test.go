package store

import (
	"encoding/json"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestDynamicQualityTransactionIsFencedAndPreservesServingLKG(t *testing.T) {
	for _, scenario := range []string{"success", "adopt_equivalent", "reject_distinct", "stale_full", "constraint_changed", "static_changed", "frozen"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := physicalDNSFixtureWithQuery(t, "", func(query map[string]any) {
				query["ecs_enabled"], query["exploration_percent"] = false, 0
				query["ordered_projection"] = platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a"}}, Overrides: []platformconfig.DNSOrderOverride{}}
				if scenario == "adopt_equivalent" || scenario == "reject_distinct" {
					policy := edgequality.DefaultNetworkPolicy()
					if scenario == "reject_distinct" {
						policy.AdvantageMS += 10
					}
					query["physical_routes"] = []platformconfig.PhysicalQualityRoute{{Hostname: "app.example.test", TrafficClass: "streaming", Policy: policy}}
				}
			})
			previous, err := platformproducer.Decode(fixture.old)
			mustNoErr(t, err)
			source, err := fixture.s.GetPlatformArtifact(previous.DNSPolicyArtifactID)
			mustNoErr(t, err)
			source.Content["generation"] = "dns-dynamic"
			policy := edgequality.DefaultNetworkPolicy()
			policy.Version = edgequality.DeliveryNetworkPolicyVersion
			source.Content["dns_query_policy"].(map[string]any)["dynamic_quality"] = &platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", Policy: policy, RefreshQueriesPerCycle: 16, RefreshConcurrency: 4}
			if scenario == "adopt_equivalent" || scenario == "reject_distinct" {
				delete(source.Content["dns_query_policy"].(map[string]any), "physical_routes")
			}
			if scenario == "constraint_changed" {
				source.Content["minimum_healthy_edges"] = 2
			}
			source = savePhysicalDNSTestArtifact(t, fixture.s, source.ArtifactKind, source.ScopeKey, "dns-dynamic", source.Content)
			next := previous
			next.Generation = "producer-dynamic"
			next.DNSPolicyArtifactID, next.DNSPolicyDigest = source.ID, source.ContentHash
			if scenario == "static_changed" {
				next.StaticIntentArtifactID = "foreign"
			}
			fixture.next = savePhysicalDNSTestArtifact(t, fixture.s, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, next.Generation, next)
			fixture.request.ProducerReconfiguration.Operation = "dynamic_quality"
			if scenario == "stale_full" {
				fixture.request.ProducerReconfiguration.ServingFull.FencingToken++
			}
			if scenario == "frozen" {
				fixture.freeze(t, "global")
			}
			fixture.bindKey(t)
			_, _, _, _, err = fixture.s.ReleasePlatformArtifact(fixture.next.ID, fixture.request, testPlatformPrincipal())
			testkit.Require(t, (err == nil) == (scenario == "success" || scenario == "adopt_equivalent"), "unexpected configuration outcome", scenario, err)
			lkg, err := fixture.s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
			testkit.Require(t, !(err != nil || !reflect.DeepEqual(lkg, &fixture.lkg)), "configuration changed positive LKG", err)
			_, full, found, err := fixture.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
			testkit.Require(t, !(err != nil || !found || full.ID != fixture.request.ProducerReconfiguration.ServingFull.ReleaseID), "configuration changed serving full", err)
		})
	}
}

func TestHostedPairedQualityHandoff(t *testing.T) {
	for _, scenario := range []string{"enable", "rollback", "threshold", "upgrade", "downgrade", "cooldown", "capture", "fleet", "capacity"} {
		t.Run(scenario, func(t *testing.T) {
			q := platformconfig.DynamicQualityPolicy{Mode: "all_dynamic", FleetDefault: "active", Policy: edgequality.DefaultLastValidPolicy(), RefreshQueriesPerCycle: 16, RefreshConcurrency: 4}
			paired := q
			paired.Comparison = model.PairedLatencyV1
			paired.Policy.AdvantageMS, paired.Policy.AdvantageRatio = 30, .10
			if scenario == "rollback" {
				q, paired = paired, q
			}
			if scenario == "upgrade" || scenario == "downgrade" {
				q = paired
				paired.Comparison = model.PairedLatencyV2
				if scenario == "downgrade" {
					q, paired = paired, q
				}
			}
			if scenario == "threshold" {
				q = paired
				paired.Policy.AdvantageMS += 10
			}
			fixture := physicalDNSFixtureWithQuery(t, "", func(query map[string]any) {
				query["ecs_enabled"], query["exploration_percent"] = false, 0
				query["ordered_projection"] = platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a"}}, Overrides: []platformconfig.DNSOrderOverride{}}
				query["dynamic_quality"] = q
			})
			before := testkit.Must(platformproducer.Decode(fixture.old))(t)
			old := testkit.Must(fixture.s.GetPlatformArtifact(before.DNSPolicyArtifactID))(t)
			static := testkit.Must(fixture.s.GetPlatformArtifact(before.StaticIntentArtifactID))(t)
			source := testkit.Must(fixture.s.GetPlatformArtifact(before.DNSPolicyArtifactID))(t)
			switch scenario {
			case "cooldown":
				paired.Policy.CooldownSeconds++
			case "capture":
				paired.RefreshQueriesPerCycle++
			case "fleet":
				paired.FleetDefault = "shadow"
			case "capacity":
				paired.Policy.MaximumNodeUtilization -= .1
			}
			source.Content["generation"] = "next-comparison"
			source.Content["dns_query_policy"].(map[string]any)["dynamic_quality"] = paired
			source = savePhysicalDNSTestArtifact(t, fixture.s, source.ArtifactKind, source.ScopeKey, "next-comparison", source.Content)
			after := before
			after.Generation, after.DNSPolicyArtifactID, after.DNSPolicyDigest = "paired-producer", source.ID, source.ContentHash
			err := platformproducer.ValidateHostedQualityUpdate(before, after, static, old, source)
			if scenario == "cooldown" || scenario == "capture" || scenario == "fleet" || scenario == "capacity" {
				testkit.WantErr(t, err, "unrelated change accepted during comparison handoff")
				return
			}
			mustNoErr(t, err)
			fixture.next = savePhysicalDNSTestArtifact(t, fixture.s, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, after.Generation, after)
			fixture.request.ProducerReconfiguration.Operation = "dynamic_quality"
			fixture.bindKey(t)
			release := testkit.Must(fixture.release())(t)
			parent, full, found, err := fixture.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
			mustNoErr(t, err)
			testkit.Require(t, found && full.ID == fixture.lkg.VerifiedByReleaseID, "changed baseline")
			ref := platformconfig.PreviousTrafficPublicationReference{
				ReleaseSetID: "prior-set", ReleaseID: "prior-release", FencingToken: 1, ReleaseSetDigest: parent.ContentHash,
				RouteArtifactID: "prior-route", RouteArtifactDigest: parent.ContentHash,
				TLSArtifactID: "prior-tls", TLSArtifactDigest: parent.ContentHash,
				DNSArtifactID: "prior-dns", DNSArtifactDigest: parent.ContentHash,
			}
			parent.Metadata[platformconfig.HostedAddressSourceMetadata] = string(testkit.Must(json.Marshal(ref))(t))
			parent.Metadata[platformconfig.HostedAddressReservationsDigestMetadata] = parent.ContentHash
			read := dnsRouteSourceReader{artifact: fixture.s.GetPlatformArtifact, release: fixture.s.GetPlatformArtifactRelease}
			mustNoErr(t, validateHostedFleetHandoff(read, release.ID, parent, full, fixture.lkg, fixture.s.platformArtifactSigningKeyring(), nil))
		})
	}
}
