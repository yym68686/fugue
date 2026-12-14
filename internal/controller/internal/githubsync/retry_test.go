package githubsync

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestBillingRetryExceptionUsesPersistedCode(t *testing.T) {
	if BillingFailure(model.Operation{ErrorMessage: "billing balance depleted"}) {
		t.Fatal("operator message alone must not change retry policy")
	}
	if !BillingFailure(model.Operation{FailureCode: model.OperationFailureCodeBillingBalanceDepleted, ErrorMessage: "resource admission is paused"}) {
		t.Fatal("persisted failure code must survive a changed operator message")
	}
}

func TestTransientGitHubRetryUsesFailureCode(t *testing.T) {
	failedAt := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	state := RetryState{
		ConsecutiveFailures: 2,
		LastFailure:         model.Operation{ID: "operation", UpdatedAt: failedAt, ErrorMessage: "context deadline exceeded"},
	}
	if RetryReady(state, failedAt.Add(time.Minute), 5*time.Minute, time.Hour) {
		t.Fatal("message text alone shortened the retry delay")
	}
	state.LastFailure.FailureCode = model.OperationFailureCodeTransient
	if !RetryReady(state, failedAt.Add(time.Minute), 5*time.Minute, time.Hour) {
		t.Fatal("persisted transient store code did not shorten the retry delay")
	}
}

func TestGitHubRetryTracksOriginAndIgnoresSystemResets(t *testing.T) {
	origin := &model.AppSource{Type: model.AppSourceTypeGitHubPublic, CommitSHA: "commit"}
	ops := []model.Operation{}
	for i := 0; i < 3; i++ {
		ops = append(ops, model.Operation{AppID: "app", Type: model.OperationTypeDeploy, Status: model.OperationStatusFailed, RequestedByID: model.OperationRequestedByGitHubSyncController, DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage}, DesiredOriginSource: origin})
	}
	ops = append(ops, model.Operation{AppID: "app", Type: model.OperationTypeImport, Status: model.OperationStatusCompleted, RequestedByType: model.ActorTypeSystem, RequestedByID: "fugue-controller/reconcile", DesiredOriginSource: origin})
	state, _ := CollectRetryStates(ops).ForCommit("app", "commit")
	testkit.Require(t, state.ConsecutiveFailures == 3, "system operation erased retry budget", state)
	ops = append(ops, model.Operation{AppID: "app", Type: model.OperationTypeImport, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "user-key", DesiredOriginSource: origin})
	if got, _ := CollectRetryStates(ops).ForCommit("app", "commit"); got.ConsecutiveFailures != 0 {
		t.Fatal("manual intent did not reset budget", got)
	}
}
