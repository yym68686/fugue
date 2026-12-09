package edgeactivation

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestRemediationRequiresHealthyActiveEpochAndInactiveTarget(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	state := model.EdgeActivationState{
		Generation: 4, Phase: model.EdgeActivationPhaseEnforced, RouteAuthority: model.EdgeRouteAuthorityActiveEpoch,
		PlanDigest: "test-plan", ReleaseID: "test-release",
	}
	epoch := model.EdgeActiveEpoch{EdgeGroupID: "edge-group", Slot: model.EdgeSlotA, ReleaseEpoch: "active", MinHealthyInstances: 1}
	instance := model.EdgeNodeInstance{
		EdgeGroupID: epoch.EdgeGroupID, Slot: epoch.Slot, ReleaseEpoch: epoch.ReleaseEpoch,
		EffectiveHealthy: true, ConsecutiveHealthy: HealthyObservationsRequired,
		LastHeartbeatAt: now.Add(-time.Second), Node: model.EdgeNode{TLSStatus: model.EdgeTLSStatusReady},
	}
	advance := model.EdgeRemediationAdvance{
		ToPhase: model.EdgeRemediationPhasePrepared, Nonce: "test-nonce", ReleaseFence: "test-fence",
		Target: model.EdgeRemediationTarget{
			EdgeGroupID: epoch.EdgeGroupID, Slot: model.EdgeSlotB, ReleaseEpoch: "inactive", FailureClass: model.EdgeRemediationReasonCrashLoop,
		},
	}
	next, err := NextRemediation(state, advance, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, now)
	testkit.NoErr(t, err)
	if state.Remediation != nil || next.Generation != state.Generation+1 || next.Remediation == nil ||
		next.Remediation.Sequence != 1 || next.Remediation.ActivationGeneration != state.Generation ||
		next.Remediation.Target != advance.Target || next.UpdatedAt != now {
		t.Fatalf("prepare did not produce a new generation with the sealed target: %+v", next.Remediation)
	}
	activeTarget := advance
	activeTarget.Target.Slot, activeTarget.Target.ReleaseEpoch = epoch.Slot, epoch.ReleaseEpoch
	if _, err := NextRemediation(state, activeTarget, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, now); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("active target must conflict, got %v", err)
	}
	instance.LastHeartbeatAt = now.Add(-time.Minute - time.Second)
	if _, err := NextRemediation(state, advance, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, now); !errors.Is(err, ErrNotReady) {
		t.Fatalf("stale active evidence must not let remediation expand, got %v", err)
	}

	commit := advance
	commit.ExpectedActionSequence = 1
	commit.ToPhase = model.EdgeRemediationPhaseCommitted
	fresh := instance
	fresh.LastHeartbeatAt = now
	committed, err := NextRemediation(next, commit, []model.EdgeNodeInstance{fresh}, []model.EdgeActiveEpoch{epoch}, now)
	if err != nil || committed.Remediation == nil || committed.Remediation.Phase != model.EdgeRemediationPhaseCommitted {
		t.Fatalf("commit matching action: %+v, %v", committed.Remediation, err)
	}
	rollback := commit
	rollback.ToPhase = model.EdgeRemediationPhaseRollbackPending
	rolled, err := NextRemediation(committed, rollback, []model.EdgeNodeInstance{instance}, []model.EdgeActiveEpoch{epoch}, now)
	if err != nil || rolled.Remediation == nil || rolled.Remediation.Phase != model.EdgeRemediationPhaseRollbackPending {
		t.Fatalf("rollback must remain possible after health deteriorates: %+v, %v", rolled.Remediation, err)
	}
}
