package edge

import (
	"fugue/internal/testkit"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
)

func TestWorkerExplicitCellScopeChecksCompiledRoutesAndForeignArtifacts(t *testing.T) {
	scope := platformconfig.AuthorityCellScope("cell-a")
	now := time.Now().UTC()
	intent := platformconfig.PlatformIntent{AuthorityCellID: "cell-a", Scope: scope, Generation: "intent", EdgeTopology: &edgetopology.Intent{SchemaVersion: edgetopology.SchemaVersion, Cells: []edgetopology.AuthorityCell{{ID: "cell-a"}}, Pools: []edgetopology.ServingPool{{ID: "pool-a"}}, Edges: []edgetopology.Edge{{ID: "edge-a", AuthorityCellID: "cell-a", ServingPoolIDs: []string{"pool-a"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "edge-a"}}}}, DNSConsumers: []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: "cell-a", Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}}, Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin:8080", Enabled: true}}}
	topology, err := platformconfig.TrafficConsumerTopologyFromIntent(intent)
	mustNoErr(t, err)
	digest, _ := platformconfig.Digest(topology)
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: intent, Policy: platformconfig.PolicySnapshot{AuthorityCellID: "cell-a", ConsumerTopologyDigest: digest, Scope: scope, Generation: "policy"}, RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now, DNSConsumers: []platformconfig.DNSConsumerObservation{{NodeID: "dns-a", EdgeGroupID: "cell-a", ObservedAt: now, A: []string{"8.8.8.8"}}}}})
	mustNoErr(t, err)
	a := compiled.RouteArtifact
	a.ID, a.ScopeKey, a.Status, a.GenerationSequence = "routes", scope, model.PlatformArtifactStatusValidated, 1
	a.ContentHash, err = platformconfig.Digest(a.Content)
	mustNoErr(t, err)
	a = testkit.Must(platformsafety.SignPlatformArtifact(a, bundleauth.NewKeyring("scope-fixture-key", "key", "", "", nil)))(t)
	assignment := model.PlatformConsumerAssignment{ExpectedConsumerSetID: "set", ReleaseSetID: "parent", ArtifactReleaseID: "release", ArtifactID: a.ID, ArtifactKind: a.ArtifactKind, ScopeKey: scope, ExpectedGeneration: a.Generation, ContentHash: a.ContentHash, GenerationSequence: 1, FencingToken: 1, ReleaseChannel: "shadow"}
	release := model.PlatformArtifactRelease{ID: "release", ArtifactID: "parent", ArtifactKind: model.PlatformArtifactKindReleaseSet, ScopeKey: scope, Generation: a.Metadata["release_set_generation"], ReleaseChannel: "shadow", Status: model.PlatformArtifactReleaseStatusActive, FencingToken: 1}
	s := NewService(config.EdgeConfig{EdgeID: "edge-a", EdgeGroupID: "cell-a", PlatformScopeKey: scope, BundleSigningKey: "scope-fixture-key", BundleSigningKeyID: "key"}, nil)
	testkit.NoErr(t, testkit.Err(s.verifyPlatformRouteCandidate(a, assignment, release)), "complete signed cell routes rejected")
	for _, other := range []string{"global", "authority-cell:cell-b"} {
		s.Config.PlatformScopeKey = other
		testkit.WantErr(t, testkit.Err(s.verifyPlatformRouteCandidate(a, assignment, release)), "foreign scope artifact accepted")
	}
	s.Config.PlatformScopeKey = scope
	routes := a.Content["routes"].([]any)
	routes[0].(map[string]any)["service_port"] = 65536
	a.ContentHash, _ = platformconfig.Digest(a.Content)
	a = testkit.Must(platformsafety.SignPlatformArtifact(a, bundleauth.NewKeyring("scope-fixture-key", "key", "", "", nil)))(t)
	assignment.ContentHash = a.ContentHash
	testkit.WantErr(t, testkit.Err(s.verifyPlatformRouteCandidate(a, assignment, release)), "scope support bypassed route validation")
}
