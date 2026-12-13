package policy

import (
	"testing"
	"time"

	"fugue/internal/model"
)

func TestLaneFor(t *testing.T) {
	for _, tc := range []struct {
		kind, actor, requester string
		lane                   Lane
	}{
		{model.OperationTypeAppCPUResize, model.ActorTypeSystem, "app-cpu-resize-reconcile", CPURequestRestore},
		{model.OperationTypeAppMemoryResize, model.ActorTypeSystem, "app-memory-resize-reconcile", CPURequestRestore},
		{model.OperationTypeAppMemoryLimitResize, model.ActorTypeSystem, model.AppMemoryLimitRestoreActor, CPURequestRestore},
		{model.OperationTypeAppCPUResize, model.ActorTypeAPIKey, "app-cpu-resize-reconcile", ForegroundActivate},
		{model.OperationTypeDeploy, model.ActorTypeSystem, model.AppMemoryLimitRestoreActor, ForegroundActivate},
		{model.OperationTypeImport, model.ActorTypeAPIKey, "user", ForegroundImport},
		{model.OperationTypeImport, model.ActorTypeSystem, model.OperationRequestedByGitHubSyncController, GitHubSyncImport},
		{model.OperationTypeDeploy, model.ActorTypeSystem, model.OperationRequestedByImageTracking, GitHubSyncActivate},
	} {
		op := model.Operation{Type: tc.kind, RequestedByType: tc.actor, RequestedByID: tc.requester}
		if got := LaneFor(op); got != tc.lane {
			t.Errorf("%s requested by %s/%s = %s, want %s", tc.kind, tc.actor, tc.requester, got, tc.lane)
		}
	}
}

func TestClaimTurnIncludesOtherLanesAndAgentOwnership(t *testing.T) {
	now := time.Now()
	op := model.Operation{ID: "b", Status: model.OperationStatusPending, CreatedAt: now}
	active := []model.Operation{op, {ID: "a", Status: model.OperationStatusPending, CreatedAt: now, RequestedByID: model.OperationRequestedByGitHubSyncController}, {ID: "c", Status: model.OperationStatusPending, CreatedAt: now}, {ID: "d", Status: model.OperationStatusWaitingAgent, CreatedAt: now.Add(time.Second)}}
	blockers := ClaimTurnBlockers(op, active)
	if len(blockers) != 2 || blockers[0].ID != "a" || blockers[1].ID != "d" {
		t.Fatalf("wrong serial order: %+v", blockers)
	}
}
