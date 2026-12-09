package githubsync

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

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
