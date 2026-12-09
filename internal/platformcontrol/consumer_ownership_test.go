package platformcontrol

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestTLSConsumerOwnerAssignmentBindingAndConvergence(t *testing.T) {
	now := time.Now().UTC()
	topology := ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "node-a", EdgeGroupID: "group-a"}}}
	set, err := BuildExpectedConsumerSet(ExpectedConsumerSetBuildRequest{ReleaseSetID: "release-set", ArtifactReleaseID: "release", ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig, ScopeKey: "global", Generation: "tls-generation", Topology: topology})
	testkit.Require(t, !(err != nil || len(set.Consumers) != 1 || set.Consumers[0].Component != model.PlatformConsumerComponentEdgeWorker), set, err)
	set.Consumers[0].Component, set.Consumers[0].ConsumerID = model.PlatformConsumerComponentCaddyEdgeFront, "caddy-edge-front:node-a"
	before, _ := json.Marshal(set)
	claims := PlatformComponentIdentityClaims{Version: "v1", CredentialID: "credential", TokenID: "token", IssuedAtUnix: now.Unix(), ExpiresAtUnix: now.Add(time.Minute).Unix(), Component: "edge-worker", NodeID: "node-a", ScopeKey: "global", ArtifactKinds: []string{set.ArtifactKind}}
	h, err := BindPlatformConsumerHeartbeatToExpectedSet(claims, set, PlatformConsumerHeartbeatEnvelope{})
	testkit.Require(t, !(err != nil || h.ConsumerID != "edge-worker:node-a" || h.ExpectedConsumerSetID != set.ID), h, err)
	for _, mutate := range []func(*PlatformComponentIdentityClaims){
		func(c *PlatformComponentIdentityClaims) { c.Component = "caddy-edge-front" },
		func(c *PlatformComponentIdentityClaims) { c.NodeID = "node-b" },
		func(c *PlatformComponentIdentityClaims) { c.ScopeKey = "other" },
		func(c *PlatformComponentIdentityClaims) {
			c.ArtifactKinds = []string{model.PlatformArtifactKindEdgeRouteBundle}
		},
	} {
		bad := claims
		mutate(&bad)
		if _, err := BindPlatformConsumerHeartbeatToExpectedSet(bad, set, PlatformConsumerHeartbeatEnvelope{}); err == nil {
			t.Fatal("foreign owner accepted", bad)
		}
	}
	projected := ProjectExpectedConsumerSetToTopology(set, topology)
	testkit.Require(t, !(projected.ID != set.ID || projected.RequiredCardinality != 1 || projected.Consumers[0].ConsumerID != "edge-worker:node-a"), projected)
	status := EvaluateConsumerConvergence(projected, []model.PlatformConsumerInstance{{ConsumerID: "caddy-edge-front:node-a", Component: "caddy-edge-front", NodeID: "node-a", ArtifactKind: set.ArtifactKind, ScopeKey: set.ScopeKey, ExpectedConsumerSetID: set.ID, IdentityVerified: true, ActualGeneration: set.ExpectedGeneration, ApplyStatus: "applied", ProbeStatus: "passed"}}, now)
	testkit.Require(t, !(status.Pass || status.RequiredPassing != 0), "old Front evidence passed", status)
	// CLI callers evaluate the immutable set without a live topology read.
	direct := EvaluateConsumerConvergence(set, nil, now)
	testkit.Require(t, !(len(direct.Assessments) != 1 || direct.Assessments[0].ConsumerID != "edge-worker:node-a"), "direct convergence skipped the owner projection", direct)
	after, _ := json.Marshal(set)
	testkit.Require(t, string(before) == string(after), "immutable TLS expectations changed")
}
