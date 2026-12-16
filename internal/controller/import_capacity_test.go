package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/sourceimport"
	"fugue/internal/testkit"
)

func TestBuilderCapacityWaitKeepsFencedOperationAcrossRestart(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "Tenant")
	project := mustCreateProject(t, state, tenant.ID, "capacity", "")
	spec := model.AppSpec{Image: "registry.example/apps/demo:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", RepoBranch: "main", CommitSHA: "new"}
	app := testkit.Must(state.CreateImportedApp(tenant.ID, project.ID, "service", "", spec, source, model.AppRoute{}))(t)
	op := testkit.Must(state.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByGitHubSyncController, DesiredSpec: &spec, DesiredSource: &source}))(t)
	op = queuetest.MustStart(t, state.OperationQueue(), op)
	svc := &Service{Store: state, Logger: log.New(io.Discard, "", 0)}
	busy := fmt.Errorf("placement: %w", sourceimport.ErrBuilderCapacityPending)
	mustNoErr(t, svc.finishManagedAttempt(t.Context(), op, busy))
	wait := testkit.Must(state.GetOperation(op.ID))(t)
	if wait.Status != model.OperationStatusPending || wait.RetryAt == nil || wait.WaitReason != model.WaitBuilderCapacity || wait.Stage != "builder_placement" || wait.CompletedAt != nil || model.OperationOccupiesControllerWorker(wait) {
		t.Fatalf("capacity wait not durable: status=%s wait=%+v", wait.Status, wait.OperationWait)
	}
	var restarted operationqueue.Queue
	_, ok, err := restarted.Claim(state.OperationQueue(), operationqueue.GitHubSyncImport, func() time.Time { return wait.RetryAt.Add(-time.Millisecond) }, nil)
	mustNoErr(t, err)
	testkit.Require(t, !ok, "retry ran before the deadline")
	next, ok, err := restarted.Claim(state.OperationQueue(), operationqueue.GitHubSyncImport, func() time.Time { return *wait.RetryAt }, nil)
	mustNoErr(t, err)
	if !ok || next.ID != op.ID || next.DesiredSource.CommitSHA != source.CommitSHA || next.OperationWait != (model.OperationWait{}) {
		t.Fatalf("same import not resumed: ok=%t id=%q wait=%+v", ok, next.ID, next.OperationWait)
	}
	if err := svc.finishManagedAttempt(t.Context(), op, busy); err != nil {
		t.Fatalf("late prior attempt should be fenced without requeue: %v", err)
	}
	current := testkit.Must(state.GetOperation(op.ID))(t)
	testkit.Require(t, current.Status == model.OperationStatusRunning && current.StartedAt != nil && !current.StartedAt.Equal(*op.StartedAt), "old worker changed the new execution attempt")
	mustNoErr(t, svc.finishManagedAttempt(t.Context(), next, busy))
	testkit.NoErr(t, testkit.Err(cancelFixtureOperation(state, next, "operator canceled")))
	mustNoErr(t, svc.finishManagedAttempt(t.Context(), next, busy))
	current = testkit.Must(state.GetOperation(op.ID))(t)
	testkit.Require(t, current.Status == model.OperationStatusCanceled, "late wait revived cancelled import")
}

func TestManagedCapacityWaitOnlyForTemporaryInitialPlacement(t *testing.T) {
	busy := sourceimport.ErrBuilderCapacityPending
	op := model.Operation{Type: model.OperationTypeImport, CreatedAt: time.Now()}
	for _, err := range []error{nil, errors.New(busy.Error()), errors.Join(busy, context.Canceled), context.DeadlineExceeded} {
		if wait := managedOperationWait(op, err); wait.Reason != "" {
			t.Fatalf("unexpected wait for %v", err)
		}
	}
	op.CreatedAt = time.Now().Add(-time.Hour)
	testkit.Require(t, managedOperationWait(op, busy).Reason == "", "old import requeued beyond budget")
	op.CreatedAt = time.Now()
	op.Type = model.OperationTypeDeploy
	testkit.Require(t, managedOperationWait(op, busy).Reason == "", "deployment routed to import queue")
}
