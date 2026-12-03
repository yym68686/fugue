package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/schemamigrate"
	"fugue/internal/store/internal/edgeactivationpg"
)

const (
	edgeActivationTestPlan     = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	edgeActivationTestEvidence = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	edgeActivationTestRecord   = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	edgeActivationTestLegacy   = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
)

func TestEdgeActivationPhasedCutoverAndCrashReplay(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, path)
	if err := s.Init(); err != nil {
		t.Fatal(err)
	}
	createEdgeInstanceControl(t, s, "edge-de-1", "edge-group-country-de")
	legacy := model.EdgeNode{ID: "edge-de-1", EdgeGroupID: "edge-group-country-de", Healthy: true, Status: model.EdgeHealthHealthy, TLSStatus: model.EdgeTLSStatusReady, RouteBundleVersion: "legacy", CaddyRouteCount: 1}
	if _, _, err := s.UpdateEdgeHeartbeat(legacy); err != nil {
		t.Fatal(err)
	}
	state, err := s.GetEdgeActivationState()
	if err != nil || state.Phase != model.EdgeActivationPhaseLegacyAuthoritative || state.RouteAuthority != model.EdgeRouteAuthorityLegacy {
		t.Fatalf("default activation drifted: state=%+v err=%v", state, err)
	}

	state = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseShadow, nil, nil, "")
	candidate := healthyEdgeTestInstance("edge-de-1", "edge-group-country-de", model.EdgeSlotB, "pod-b", "release-b")
	heartbeatEdgeInstanceTwice(t, s, candidate)
	expected := []model.EdgeExpectedInstance{{EdgeID: candidate.EdgeID, EdgeGroupID: candidate.EdgeGroupID, Slot: candidate.Slot, InstanceUID: candidate.InstanceUID, ReleaseEpoch: candidate.ReleaseEpoch}}
	epochs := []model.EdgeActiveEpoch{{EdgeGroupID: candidate.EdgeGroupID, Slot: candidate.Slot, ReleaseEpoch: candidate.ReleaseEpoch, FenceSequence: 2, MinHealthyInstances: 1}}
	state = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseFenced, expected, epochs, "")
	nodes, _, err := s.ListActiveEdgeNodes(candidate.EdgeGroupID)
	if err != nil || len(nodes) != 1 || nodes[0].RouteBundleVersion != "legacy" {
		t.Fatalf("phase2 must leave legacy routing authoritative: nodes=%+v err=%v", nodes, err)
	}
	readObserved := func() ([]model.EdgeNode, model.EdgeActivationState, error) {
		tx, err := s.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			return nil, model.EdgeActivationState{}, err
		}
		defer tx.Rollback()
		return edgeactivationpg.ListObservedRouteNodes(t.Context(), tx)
	}
	if _, err := s.db.ExecContext(t.Context(), schemamigrate.PassiveASNWorkerSQL); err != nil {
		t.Fatal(err)
	}
	readProjected := func(s *Store) []byte {
		t.Helper()
		var raw []byte
		err := s.db.QueryRowContext(t.Context(), `SELECT nodes FROM fugue_passive_asn.route_inventory_v1()`).Scan(&raw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
		return raw
	}
	if observed, activation, err := readObserved(); err != nil || len(observed) != 1 ||
		observed[0].ID != legacy.ID || observed[0].RouteBundleVersion != legacy.RouteBundleVersion ||
		observed[0].TokenHash != "" || activation.Generation != state.Generation || activation.RouteAuthority != model.EdgeRouteAuthorityLegacy {
		t.Fatalf("observation did not match authoritative legacy inventory: nodes=%+v activation=%+v err=%v", observed, activation, err)
	}
	if err := s.RefreshPassiveASNRouteInventory(t.Context()); err != nil {
		t.Fatal(err)
	}
	var projected []evidence.RouteNode
	raw := readProjected(s)
	if err := json.Unmarshal(raw, &projected); err != nil || len(projected) != 1 ||
		projected[0].ID != legacy.ID || projected[0].RouteBundleVersion != legacy.RouteBundleVersion ||
		strings.Contains(string(raw), "token_") {
		t.Fatalf("wrong projected legacy inventory: %s, err=%v", raw, err)
	}

	state = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseActive, expected, nil, "api-generation-7")
	if raw := readProjected(s); raw != nil {
		t.Fatal("previously selected legacy inventory was still visible after changing authority")
	}
	if _, err := s.db.ExecContext(t.Context(), `UPDATE fugue_passive_asn.legacy_route_inventory
		SET activation_generation = $1, observed_at = now()`, state.Generation); err != nil {
		t.Fatal(err)
	}
	if raw := readProjected(s); raw != nil {
		t.Fatal("fresh legacy inventory in the current generation was still visible under the active epoch")
	}
	nodes, _, err = s.ListActiveEdgeNodes(candidate.EdgeGroupID)
	if err != nil || len(nodes) != 1 || !nodes[0].Healthy || nodes[0].RouteBundleVersion != "routegen-current" {
		t.Fatalf("phase3 did not atomically select candidate: nodes=%+v err=%v", nodes, err)
	}
	if len(state.Receipts) != 3 || state.RouteAuthority != model.EdgeRouteAuthorityActiveEpoch || state.SoakStartedAt == nil {
		t.Fatalf("cutover receipt state drifted: %+v", state)
	}
	if observed, activation, err := readObserved(); err != nil || len(observed) != 1 ||
		observed[0].ID != candidate.EdgeID || observed[0].RouteBundleVersion != "routegen-current" ||
		observed[0].TokenHash != "" || activation.Generation != state.Generation || activation.RouteAuthority != model.EdgeRouteAuthorityActiveEpoch {
		t.Fatalf("observation lacks the active epoch identity: nodes=%+v activation=%+v err=%v", observed, activation, err)
	}
	if err := s.RefreshPassiveASNRouteInventory(t.Context()); err != nil {
		t.Fatal(err)
	}
	raw = readProjected(s)
	projected = nil
	if err := json.Unmarshal(raw, &projected); err != nil || len(projected) != 1 || projected[0].ID != candidate.EdgeID ||
		projected[0].RouteBundleVersion != "routegen-current" || !projected[0].Healthy || strings.Contains(string(raw), "token_") {
		t.Fatalf("wrong projected inventory: %s, err=%v", raw, err)
	}
	if _, err := s.db.ExecContext(t.Context(), `UPDATE fugue_passive_asn.route_inventory SET observed_at = now()-interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	if raw := readProjected(s); raw != nil {
		t.Fatal("expired inventory was still visible")
	}
	if err := s.RefreshPassiveASNRouteInventory(t.Context()); err != nil || readProjected(s) == nil {
		t.Fatalf("failed to refresh expired inventory: %v", err)
	}

	reopened := newStoreTestDatabase(t, path)
	if err := reopened.Init(); err != nil {
		t.Fatalf("reopen after cutover: %v", err)
	}
	replayed, err := reopened.GetEdgeActivationState()
	if err != nil || replayed.Generation != state.Generation || replayed.Phase != state.Phase || len(replayed.Receipts) != len(state.Receipts) {
		t.Fatalf("durable activation replay drifted: state=%+v err=%v", replayed, err)
	}
	state = advanceEdgeActivationTest(t, reopened, replayed, model.EdgeActivationPhaseEnforced, expected, nil, "api-generation-7")
	if raw := readProjected(reopened); raw != nil {
		t.Fatal("previous activation generation was still visible")
	}
	if _, _, err := reopened.UpdateEdgeHeartbeat(legacy); !isEdgeFlatWriteFence(err) {
		t.Fatalf("phase4 must fence legacy route-health writes, got %v", err)
	}
	if state.Phase != model.EdgeActivationPhaseEnforced || len(state.Receipts) != 4 {
		t.Fatalf("enforced state drifted: %+v", state)
	}
}

func isEdgeFlatWriteFence(err error) bool {
	var rejected interface{ SQLState() string }
	return errors.As(err, &rejected) && rejected.SQLState() == "55000"
}

func TestEdgeActivationRejectsSkippedOrUnhealthyFence(t *testing.T) {
	t.Parallel()
	s := newEdgeInstanceTestStore(t)
	createEdgeInstanceControl(t, s, "edge-us-1", "edge-group-country-us")
	state, _ := s.GetEdgeActivationState()
	advance := edgeActivationTestAdvance(state, model.EdgeActivationPhaseActive, nil, nil, "api-generation-1")
	if _, err := s.AdvanceEdgeActivation(advance); !errors.Is(err, ErrConflict) {
		t.Fatalf("phase skip must conflict, got %v", err)
	}
	state = advanceEdgeActivationTest(t, s, state, model.EdgeActivationPhaseShadow, nil, nil, "")
	instance := healthyEdgeTestInstance("edge-us-1", "edge-group-country-us", model.EdgeSlotB, "pod-b", "release-b")
	if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
		t.Fatal(err)
	}
	expected := []model.EdgeExpectedInstance{{EdgeID: instance.EdgeID, EdgeGroupID: instance.EdgeGroupID, Slot: instance.Slot, InstanceUID: instance.InstanceUID, ReleaseEpoch: instance.ReleaseEpoch}}
	epochs := []model.EdgeActiveEpoch{{EdgeGroupID: instance.EdgeGroupID, Slot: instance.Slot, ReleaseEpoch: instance.ReleaseEpoch, FenceSequence: 1, MinHealthyInstances: 1}}
	advance = edgeActivationTestAdvance(state, model.EdgeActivationPhaseFenced, expected, epochs, "")
	if _, err := s.AdvanceEdgeActivation(advance); !errors.Is(err, ErrEdgeInstanceFencingNotReady) {
		t.Fatalf("one healthy observation must not pass phase2, got %v", err)
	}
}

func advanceEdgeActivationTest(t *testing.T, s *Store, current model.EdgeActivationState, phase string, expected []model.EdgeExpectedInstance, epochs []model.EdgeActiveEpoch, apiGeneration string) model.EdgeActivationState {
	t.Helper()
	next, err := s.AdvanceEdgeActivation(edgeActivationTestAdvance(current, phase, expected, epochs, apiGeneration))
	if err != nil {
		t.Fatalf("advance %s -> %s: %v", current.Phase, phase, err)
	}
	return next
}

func edgeActivationTestAdvance(current model.EdgeActivationState, phase string, expected []model.EdgeExpectedInstance, epochs []model.EdgeActiveEpoch, apiGeneration string) model.EdgeActivationAdvance {
	return model.EdgeActivationAdvance{
		ExpectedGeneration: current.Generation, ToPhase: phase,
		PlanDigest: edgeActivationTestPlan, EvidenceDigest: edgeActivationTestEvidence,
		ReleaseID: "release-test", ReleaseRecordUID: "record-uid", ReleaseRecordVersion: "10", ReleaseRecordDigest: edgeActivationTestRecord,
		ExpectedInstances: expected, ActiveEpochs: epochs, LegacySnapshotDigest: edgeActivationTestLegacy,
		APIReplicaGeneration: apiGeneration, Actor: "bootstrap/test",
		ReleaseFence: "github:test/repo:1:1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		PhaseNonce:   fmt.Sprintf("sha256:%064x", current.Generation), AuthorizationDigest: "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		AuthorizationKeyID: "test-key", AuthorizationKeyGeneration: "generation-test", AuthorizationRunnerObservedSecretUID: "secret-uid", AuthorizationRunnerObservedSecretVersion: "1",
	}
}
