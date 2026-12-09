package platformcontrol

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBuildExpectedConsumerSetIsDeterministicAndScoped(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 0, 0, 0, 0, time.UTC)
	edgeUS := model.EdgeNode{ID: "edge-us-1", EdgeGroupID: "edge-group-us", Country: "us", Region: "us-west", Status: model.EdgeHealthHealthy}
	edgeDE := model.EdgeNode{ID: "edge-de-1", EdgeGroupID: "edge-group-de", Country: "de", Region: "eu-central", Status: model.EdgeHealthHealthy}
	req := ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        model.PlatformArtifactScope{Country: "US"},
		ScopeKey:     "country:us",
		Generation:   "route-gen-7",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{
			EdgeNodes: []model.EdgeNode{edgeDE, edgeUS},
		},
	}
	first, err := BuildExpectedConsumerSet(req)
	testkit.NoErrf(t, err, "build expected consumer set: %v", err)
	req.Topology.EdgeNodes = []model.EdgeNode{edgeUS, edgeDE}
	second, err := BuildExpectedConsumerSet(req)
	testkit.NoErrf(t, err, "build reordered expected consumer set: %v", err)
	testkit.Requiref(t, !(first.TopologyRevision != second.TopologyRevision || first.ID != second.ID), "topology revision must be order-independent: first=%+v second=%+v", first, second)
	testkit.Requiref(t, !(!first.RequiresConsumers || first.RequiredCardinality != 1 || first.OptionalCardinality != 0), "expected one edge worker owner for one scoped edge, got %+v", first)
	for _, consumer := range first.Consumers {
		testkit.Requiref(t, !(consumer.NodeID != edgeUS.ID || consumer.FailureDomain == "" || consumer.Cohort != edgeUS.EdgeGroupID ||
			consumer.ExpectedProtocolVersion != model.PlatformConsumerProtocolVersionV1 || consumer.ExpectedSchemaVersion != model.PlatformConsumerSchemaVersionV1 ||
			consumer.HeartbeatDeadline.IsZero() || consumer.ConvergenceDeadline.IsZero()), "unexpected scoped consumer: %+v", consumer)
	}
}

func TestProjectExpectedConsumerSetToTopologyDropsRemovedNodesWithoutMutatingSet(t *testing.T) {
	now := time.Date(2026, 7, 10, 0, 0, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle, ScopeKey: "global", Generation: "route-gen", PreparedAt: now, Topology: ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "old", EdgeGroupID: "group"}, {ID: "current", EdgeGroupID: "group"}}}})
	projected := ProjectExpectedConsumerSetToTopology(set, ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "current", EdgeGroupID: "group"}}})
	testkit.Requiref(t, !(len(set.Consumers) != 2 || len(projected.Consumers) != 1 || projected.RequiredCardinality != 1), "removed topology was not projected safely: persisted=%+v projected=%+v", set, projected)
	testkit.Require(t, !(len(set.Consumers) != 2 || set.RequiredCardinality != 2), "persisted expected set was mutated")
}

func TestEvaluateConsumerConvergenceRequiresAllExpectedConsumers(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 1, 0, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		ScopeKey:     "global",
		Generation:   "route-gen-8",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{
			ID: "edge-1", EdgeGroupID: "edge-group-1", Status: model.EdgeHealthHealthy,
		}, {ID: "edge-2", EdgeGroupID: "edge-group-1", Status: model.EdgeHealthHealthy}}},
	})

	observed := []model.PlatformConsumerInstance{
		passingConsumer(set.Consumers[0], now.Add(20*time.Second)),
		passingConsumer(set.Consumers[1], now.Add(20*time.Second)),
	}
	status := EvaluateConsumerConvergence(set, observed, now.Add(30*time.Second))
	testkit.Requiref(t, !(!status.Pass || status.State != model.InvariantEvidenceStatePass || status.RequiredPassing != 2 || status.RequiredObserved != 2), "expected complete convergence, got %+v", status)

	status = EvaluateConsumerConvergence(set, observed[:1], now.Add(30*time.Second))
	testkit.Requiref(t, !(status.Pass || status.State != model.InvariantEvidenceStateUnknown || status.RequiredObserved != 1), "missing required consumer must be unknown and blocking, got %+v", status)
}

func TestEvaluateConsumerConvergenceBlocksCardinalityMismatch(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 1, 30, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		ScopeKey:     "global",
		Generation:   "route-gen-cardinality",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{
			ID: "edge-cardinality-1", EdgeGroupID: "edge-group-cardinality", Status: model.EdgeHealthHealthy,
		}, {ID: "edge-cardinality-2", EdgeGroupID: "edge-group-cardinality", Status: model.EdgeHealthHealthy}}},
	})
	observed := []model.PlatformConsumerInstance{
		passingConsumer(set.Consumers[0], now),
		passingConsumer(set.Consumers[1], now),
	}

	t.Run("missing required heartbeat", func(t *testing.T) {
		status := EvaluateConsumerConvergence(set, observed[:1], now)
		testkit.Requiref(t, !(status.Pass || status.RequiredObserved != 1 || status.RequiredExpected != 2), "missing required heartbeat must block expansion: %+v", status)
	})

	t.Run("expected cardinality metadata mismatch", func(t *testing.T) {
		inconsistent := set
		inconsistent.RequiredCardinality++
		status := EvaluateConsumerConvergence(inconsistent, observed, now)
		testkit.Requiref(t, !(status.Pass || status.RequiredPassing == status.RequiredExpected), "inconsistent ExpectedConsumerSet cardinality must block expansion: %+v", status)
	})

	t.Run("unexpected consumer", func(t *testing.T) {
		unexpected := passingConsumer(set.Consumers[0], now)
		unexpected.ConsumerID = "unexpected-edge-worker"
		status := EvaluateConsumerConvergence(set, append(observed, unexpected), now)
		testkit.Requiref(t, !(status.Pass || status.State != model.InvariantEvidenceStateFail || len(status.UnexpectedConsumers) != 1), "unexpected consumer must fail closed: %+v", status)
	})
}

func TestEvaluateConsumerConvergenceRejectsZeroConsumerStaleAndEmptyEvidence(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 2, 0, 0, 0, time.UTC)
	emptySet := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle,
		ScopeKey:     "global",
		Generation:   "dns-gen-2",
		PreparedAt:   now,
	})
	emptyStatus := EvaluateConsumerConvergence(emptySet, nil, now)
	testkit.Requiref(t, !(emptyStatus.Pass || emptyStatus.State != model.InvariantEvidenceStateUnknown), "zero expected consumers for a consumer-backed artifact must not pass: %+v", emptyStatus)

	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle,
		ScopeKey:     "global",
		Generation:   "dns-gen-2",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{DNSNodes: []model.DNSNode{{
			ID: "dns-1", EdgeGroupID: "edge-group-1", Zone: "fugue.pro", Status: model.EdgeHealthHealthy,
		}}},
	})
	stale := passingConsumer(set.Consumers[0], now.Add(-5*time.Minute))
	status := EvaluateConsumerConvergence(set, []model.PlatformConsumerInstance{stale}, now)
	testkit.Requiref(t, !(status.Pass || status.State != model.InvariantEvidenceStateStale), "stale heartbeat must not pass: %+v", status)

	empty := passingConsumer(set.Consumers[0], now)
	empty.DesiredGeneration = ""
	empty.ApplyStatus = ""
	empty.ProbeStatus = "unknown"
	status = EvaluateConsumerConvergence(set, []model.PlatformConsumerInstance{empty}, now)
	testkit.Requiref(t, !(status.Pass || status.State != model.InvariantEvidenceStateUnknown), "empty or unknown consumer evidence must not pass: %+v", status)
}

func TestEvaluateConsumerConvergenceRejectsDriftIdentityAndExpiredLKG(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 3, 0, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindNodeDesiredState,
		ScopeKey:     "global",
		Generation:   "node-gen-4",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{NodeUpdaters: []model.NodeUpdater{{
			ID: "updater-1", ClusterNodeName: "node-1", Status: model.NodeUpdaterStatusActive,
		}}},
	})
	testkit.Requiref(t, !(len(set.Consumers) != 1 || set.Consumers[0].Component != model.PlatformConsumerComponentNodeUpdater), "node desired state must target the node-updater identity, got %+v", set.Consumers)
	bad := passingConsumer(set.Consumers[0], now)
	bad.Component = model.PlatformConsumerComponentRuntimeAgent
	bad.ActualGeneration = "node-gen-3"
	bad.LKGExpired = true
	status := EvaluateConsumerConvergence(set, []model.PlatformConsumerInstance{bad}, now)
	testkit.Requiref(t, !(status.Pass || status.State != model.InvariantEvidenceStateFail), "identity mismatch, generation drift, and expired LKG must fail: %+v", status)
}

func TestNodeGuardianPolicyUsesDedicatedGuardianIdentity(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 3, 30, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindNodeGuardianPolicy,
		ScopeKey:     "global",
		Generation:   "guardian-gen-2",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{NodeUpdaters: []model.NodeUpdater{{
			ID: "updater-1", ClusterNodeName: "node-1", Status: model.NodeUpdaterStatusActive,
		}}},
	})
	testkit.Requiref(t, !(len(set.Consumers) != 1 || set.Consumers[0].Component != model.PlatformConsumerComponentNodeGuardian), "guardian policy must target the dedicated guardian identity, got %+v", set.Consumers)
}

func TestEvaluateConsumerConvergenceSupportsExplicitNNMinusOneCompatibility(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 4, 0, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindRuntimePlacementPlan,
		ScopeKey:     "global",
		Generation:   "placement-gen-5",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{Runtimes: []model.Runtime{{
			ID: "runtime-1", ClusterNodeName: "node-1", Status: model.RuntimeStatusActive,
		}}},
	})
	set.Consumers[0].ExpectedProtocolVersion = "v2"
	set.Consumers[0].AcceptedProtocolVersions = []string{"v2", "v1"}
	set.Consumers[0].ExpectedSchemaVersion = "v2"
	set.Consumers[0].AcceptedSchemaVersions = []string{"v2", "v1"}
	set.Consumers[0].CompatibilityCapabilities = []string{"mixed-version-read"}
	consumer := passingConsumer(set.Consumers[0], now)
	consumer.ProtocolVersion = "v1"
	consumer.SchemaVersion = "v1"
	consumer.CompatibilityCapabilities = []string{"mixed-version-read"}
	status := EvaluateConsumerConvergence(set, []model.PlatformConsumerInstance{consumer}, now)
	testkit.Requiref(t, status.Pass, "explicit N/N-1 compatibility must pass: %+v", status)
}

func TestOptionalOfflineConsumerDoesNotBlockRequiredConsumer(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 10, 5, 0, 0, 0, time.UTC)
	set := mustBuildExpectedConsumerSet(t, ExpectedConsumerSetBuildRequest{
		ArtifactKind: model.PlatformArtifactKindRuntimeContinuityPlan,
		ScopeKey:     "global",
		Generation:   "continuity-gen-3",
		PreparedAt:   now,
		Topology: ExpectedConsumerTopology{Runtimes: []model.Runtime{
			{ID: "runtime-active", Status: model.RuntimeStatusActive},
			{ID: "runtime-offline", Status: model.RuntimeStatusOffline},
		}},
	})
	testkit.Requiref(t, !(set.RequiredCardinality != 1 || set.OptionalCardinality != 1), "expected one required and one optional runtime, got %+v", set)
	var required model.PlatformExpectedConsumer
	for _, consumer := range set.Consumers {
		if consumer.Required {
			required = consumer
		}
	}
	status := EvaluateConsumerConvergence(set, []model.PlatformConsumerInstance{passingConsumer(required, now)}, now)
	testkit.Requiref(t, !(!status.Pass || status.State != model.InvariantEvidenceStatePass), "missing optional consumer must not block required convergence: %+v", status)
}

func mustBuildExpectedConsumerSet(t *testing.T, req ExpectedConsumerSetBuildRequest) model.PlatformExpectedConsumerSet {
	t.Helper()
	set, err := BuildExpectedConsumerSet(req)
	testkit.NoErrf(t, err, "build expected consumer set: %v", err)
	return set
}

func passingConsumer(expected model.PlatformExpectedConsumer, observedAt time.Time) model.PlatformConsumerInstance {
	return model.PlatformConsumerInstance{
		ConsumerID:                expected.ConsumerID,
		Component:                 expected.Component,
		NodeID:                    expected.NodeID,
		ArtifactKind:              expected.ArtifactKind,
		ScopeKey:                  expected.ScopeKey,
		ProtocolVersion:           expected.ExpectedProtocolVersion,
		SchemaVersion:             expected.ExpectedSchemaVersion,
		CompatibilityCapabilities: append([]string(nil), expected.CompatibilityCapabilities...),
		DesiredGeneration:         expected.ExpectedGeneration,
		ActualGeneration:          expected.ExpectedGeneration,
		LKGGeneration:             "verified-lkg",
		ApplyStatus:               model.PlatformConsumerApplyStatusApplied,
		ProbeStatus:               model.PlatformConsumerProbeStatusPassed,
		LastHeartbeatAt:           observedAt,
		UpdatedAt:                 observedAt,
	}
}

func TestProjectExpectedConsumerSetProjectsLegacyCaddyOwnerToWorker(t *testing.T) {
	now := time.Date(2026, 7, 10, 0, 0, 0, 0, time.UTC)
	set := model.PlatformExpectedConsumerSet{
		ArtifactKind:        model.PlatformArtifactKindEdgeRouteBundle,
		RequiredCardinality: 2,
		RequiresConsumers:   true,
		Consumers: []model.PlatformExpectedConsumer{
			{ConsumerID: "edge-worker:edge-1", Component: model.PlatformConsumerComponentEdgeWorker, NodeID: "edge-1", Required: true},
			{ConsumerID: "caddy-edge-front:edge-1", Component: model.PlatformConsumerComponentCaddyEdgeFront, NodeID: "edge-1", Required: true},
		},
	}
	projected := ProjectExpectedConsumerSetToTopology(set, ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "edge-1"}}})
	testkit.Requiref(t, !(len(projected.Consumers) != 1 || projected.Consumers[0].Component != model.PlatformConsumerComponentEdgeWorker ||
		len(projected.Consumers[0].CompatibilityCapabilities) != 1 || projected.Consumers[0].CompatibilityCapabilities[0] != "caddy_apply_probe"), "legacy caddy owner was not projected to worker capability: %+v", projected)
	if len(set.Consumers) != 2 || set.RequiredCardinality != 2 || now.IsZero() {
		// Keep the persisted input untouched; now only documents deterministic test time.
		t.Fatalf("legacy expected set was mutated: %+v", set)
	}
}
