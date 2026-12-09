package platformcontrol

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestWorkerReplacementEnrollmentUsesOnlyFreshExactIdentity(t *testing.T) {
	now := time.Now().UTC()
	legacy := platformComponentTestClaims()
	legacy.NodeID, legacy.ScopeKey, legacy.CredentialID = "node-a", "global", "kubernetes:test:worker:pod-uid"
	legacy.ArtifactKinds = []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig}
	replacement := legacy
	replacement.WorkerEnrollmentID = strings.Repeat("a", 32)
	replacement.WorkerFrontServiceUID = "11111111-1111-1111-1111-111111111111"
	token, err := IssuePlatformComponentIdentity(platformComponentTestKeyring(), replacement, now, time.Minute)
	testkit.NoErr(t, err)
	replacement, err = ParsePlatformComponentIdentity(platformComponentTestKeyring(), token, now)
	testkit.Require(t, !(err != nil || replacement.ConsumerID() == legacy.ConsumerID() || replacement.WorkerFrontServiceUID != "11111111-1111-1111-1111-111111111111"), "replacement acquired legacy identity", err)
	for _, kind := range replacement.ArtifactKinds {
		topology := ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: replacement.NodeID, EdgeGroupID: "edge-group-a"}}, WorkerEnrollments: map[string]string{replacement.NodeID: replacement.WorkerEnrollmentID}}
		set, err := BuildExpectedConsumerSet(ExpectedConsumerSetBuildRequest{ReleaseSetID: "release-set", ArtifactKind: kind, Generation: "generation", ScopeKey: "global", Topology: topology, PreparedAt: now})
		testkit.Require(t, !(err != nil || len(set.Consumers) != 1 || set.Consumers[0].ConsumerID != replacement.ConsumerID() || set.Consumers[0].NodeID != replacement.NodeID), "physical and logical membership were not kept separate", set, err)
		if _, err := BindPlatformConsumerHeartbeatToExpectedSet(replacement, set, PlatformConsumerHeartbeatEnvelope{}); err != nil {
			t.Fatal("replacement could not report its own expectation", err)
		}
		if _, err := BindPlatformConsumerHeartbeatToExpectedSet(legacy, set, PlatformConsumerHeartbeatEnvelope{}); err == nil {
			t.Fatal("legacy credential inherited the new membership")
		}
		if _, err := BindPlatformConsumerHeartbeatToExpectedSet(replacement, set, PlatformConsumerHeartbeatEnvelope{ConsumerID: legacy.ConsumerID()}); err == nil {
			t.Fatal("replacement could report as the legacy identity")
		}
		fact := model.PlatformConsumerInstance{ConsumerID: legacy.ConsumerID(), Component: legacy.Component, NodeID: legacy.NodeID, IdentityVerified: true, ArtifactKind: kind, ScopeKey: "global"}
		if out := EvaluateConsumerConvergence(set, []model.PlatformConsumerInstance{fact}, now); out.Pass || out.RequiredObserved != 0 {
			t.Fatal("replacement reused old evidence", out)
		}
		if projected := ProjectExpectedConsumerSetToTopology(set, topology); projected.RequiredCardinality != 1 {
			t.Fatal("enrollment lost when evaluating convergence", projected)
		}
	}
	for _, invalid := range []PlatformComponentIdentityClaims{
		{Component: replacement.Component, NodeID: replacement.NodeID, ScopeKey: "global", WorkerEnrollmentID: replacement.WorkerEnrollmentID, CredentialID: "unbound", ArtifactKinds: replacement.ArtifactKinds},
		{Component: replacement.Component, NodeID: replacement.NodeID, ScopeKey: "global", AuthorityID: "cell-a", WorkerEnrollmentID: replacement.WorkerEnrollmentID, CredentialID: replacement.CredentialID, ArtifactKinds: replacement.ArtifactKinds},
		{Component: replacement.Component, NodeID: replacement.NodeID, ScopeKey: "global", WorkerFrontServiceUID: replacement.WorkerFrontServiceUID, CredentialID: replacement.CredentialID, ArtifactKinds: replacement.ArtifactKinds},
		{Component: replacement.Component, NodeID: replacement.NodeID, ScopeKey: "global", WorkerEnrollmentID: replacement.WorkerEnrollmentID, WorkerFrontServiceUID: "not-a-service-uid", CredentialID: replacement.CredentialID, ArtifactKinds: replacement.ArtifactKinds},
	} {
		if _, err := IssuePlatformComponentIdentity(platformComponentTestKeyring(), invalid, now, time.Minute); err == nil {
			t.Fatal("replacement identity accepted a foreign scope or unbound credential")
		}
	}
}

func TestAuthorityConsumersKeepStableNodeAndSeparateExpectedOwnership(t *testing.T) {
	now := time.Now().UTC()
	topology := ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{
		{ID: "node-a", EdgeGroupID: "edge-group-old"},
		{ID: "node-a", EdgeGroupID: "cell-a"},
		{ID: "node-a", EdgeGroupID: "cell-b"},
	}}
	for _, kind := range []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindCaddyRouteConfig} {
		t.Run(kind, func(t *testing.T) {
			set, err := BuildExpectedConsumerSet(ExpectedConsumerSetBuildRequest{ReleaseSetID: "release-set", ArtifactKind: kind, Generation: "generation", ScopeKey: "global", PreparedAt: now, Topology: topology})
			testkit.Require(t, !(err != nil || len(set.Consumers) != 3 || set.RequiredCardinality != 3), "overlapping stable node was deduplicated", set, err)
			before, _ := json.Marshal(set)
			for _, authority := range []string{"", "cell-a", "cell-b"} {
				claims := platformComponentTestClaims()
				claims.NodeID, claims.AuthorityID, claims.ArtifactKinds = "node-a", authority, []string{kind}
				token, err := IssuePlatformComponentIdentity(platformComponentTestKeyring(), claims, now, time.Minute)
				testkit.NoErr(t, err)
				claims, err = ParsePlatformComponentIdentity(platformComponentTestKeyring(), token, now)
				testkit.Require(t, !(err != nil || claims.AuthorityID != authority), claims, err)
				h, err := BindPlatformConsumerHeartbeatToExpectedSet(claims, set, PlatformConsumerHeartbeatEnvelope{})
				testkit.Require(t, !(err != nil || h.NodeID != "node-a" || h.ConsumerID != claims.ConsumerID()), h, err)
				for _, other := range []string{"edge-worker:node-a", "edge-worker:cell-a:node-a", "edge-worker:cell-b:node-a"} {
					if other == h.ConsumerID {
						continue
					}
					if _, err := BindPlatformConsumerHeartbeatToExpectedSet(claims, set, PlatformConsumerHeartbeatEnvelope{ConsumerID: other}); err == nil {
						t.Fatal("credential crossed authority", authority, other)
					}
				}
			}
			// Only the exact remaining authority survives projection. Historical
			// expectations remain immutable; a new cell receives no old facts.
			projected := ProjectExpectedConsumerSetToTopology(set, ExpectedConsumerTopology{EdgeNodes: topology.EdgeNodes[1:2]})
			testkit.Require(t, !(projected.RequiredCardinality != 1 || projected.Consumers[0].ConsumerID != "edge-worker:cell-a:node-a" || projected.Consumers[0].AuthorityID != "cell-a"), projected)
			legacy := model.PlatformConsumerInstance{ConsumerID: "edge-worker:node-a", Component: "edge-worker", NodeID: "node-a", ArtifactKind: kind, ScopeKey: "global", IdentityVerified: true}
			convergence := EvaluateConsumerConvergence(projected, []model.PlatformConsumerInstance{legacy}, now)
			testkit.Require(t, !(convergence.RequiredObserved != 0 || convergence.Pass), "legacy evidence became neutral evidence", convergence)
			after, _ := json.Marshal(set)
			testkit.Require(t, string(before) == string(after), "projection mutated immutable set")
		})
	}
}

func TestScopedConsumerRejectsInvalidOrUnboundAuthority(t *testing.T) {
	now := time.Now().UTC()
	for _, authority := range []string{"cell-", "cell-A", " cell-a", "cell-a/other", "cell-a:other", "edge-group-a"} {
		claims := platformComponentTestClaims()
		claims.AuthorityID = authority
		if _, err := IssuePlatformComponentIdentity(platformComponentTestKeyring(), claims, now, time.Minute); err == nil {
			t.Fatal("invalid authority accepted", authority)
		}
	}
	claims := platformComponentTestClaims()
	claims.AuthorityID, claims.Component = "cell-a", model.PlatformConsumerComponentNodeUpdater
	if _, err := IssuePlatformComponentIdentity(platformComponentTestKeyring(), claims, now, time.Minute); err == nil {
		t.Fatal("unrelated node component acquired cell authority")
	}
	claims.Component, claims.NodeID = model.PlatformConsumerComponentEdgeWorker, "other:node"
	if _, err := IssuePlatformComponentIdentity(platformComponentTestKeyring(), claims, now, time.Minute); err == nil {
		t.Fatal("ambiguous consumer ID accepted")
	}
	legacy := PlatformComponentIdentityClaims{Component: "edge-worker", NodeID: "node-a"}
	testkit.Require(t, !ExpectedConsumerIdentityMatches(model.PlatformExpectedConsumer{ConsumerID: "edge-worker:node-a", Component: "edge-worker", NodeID: "node-a", Cohort: "cell-a"}, legacy), "legacy representation authorized a neutral cohort")
	dns := PlatformComponentIdentityClaims{Component: "dns-server", NodeID: "node-a"}
	testkit.Require(t, !ExpectedConsumerIdentityMatches(model.PlatformExpectedConsumer{ConsumerID: "dns-server:node-a", Component: "dns-server", NodeID: "node-a", Cohort: "cell-a"}, dns), "legacy DNS identity acquired a neutral receipt")
}

func TestScopedTLSOwnerProjectionPreservesAuthority(t *testing.T) {
	set := model.PlatformExpectedConsumerSet{ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig, ScopeKey: "global", Consumers: []model.PlatformExpectedConsumer{{Component: "caddy-edge-front", NodeID: "node-a", AuthorityID: "cell-a", ConsumerID: "caddy-edge-front:cell-a:node-a", Cohort: "cell-a", ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig, ScopeKey: "global"}}}
	projected := ProjectExpectedConsumerOwners(set)
	testkit.Require(t, !(projected.Consumers[0].ConsumerID != "edge-worker:cell-a:node-a" || projected.Consumers[0].AuthorityID != "cell-a"), projected)
	set.Consumers[0].Cohort = "cell-b"
	testkit.Require(t, ProjectExpectedConsumerOwners(set).Consumers[0].Component == "caddy-edge-front", "foreign authority owner adopted")
}
