package operationqueue

import (
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue/policy"
	"fugue/internal/operationqueue/topology"
	"fugue/internal/testkit"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestGitHubTopologyActivationRequiresInstalledAndReadyExactCommit(t *testing.T) {
	now := time.Now()
	source := func(service, commit string) *model.AppSource {
		return &model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/fixture", RepoBranch: "main", CommitSHA: commit, ComposeService: service}
	}
	web := model.App{ID: "web", TenantID: "tenant", ProjectID: "project", Source: source("web", "old")}
	api := model.App{ID: "api", TenantID: "tenant", ProjectID: "project", Source: source("api", "old"), Spec: model.AppSpec{Replicas: 1, ComposeRuntime: &model.AppComposeRuntime{GitHubTopologyManaged: true, Readiness: &model.AppExecReadiness{Command: []string{"true"}}}}, Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1, CurrentReleaseReadyAt: &now}}
	op := model.Operation{ID: "deploy", AppID: web.ID, Type: model.OperationTypeDeploy, RequestedByID: model.OperationRequestedByGitHubSyncController, CreatedAt: now, DesiredSource: source("web", "target"), DesiredSpec: &model.AppSpec{ComposeRuntime: &model.AppComposeRuntime{GitHubTopologyManaged: true, GitHubDependencyApps: map[string]string{"api": api.ID}, HealthyServices: []string{"api"}}}}
	claim := func(at time.Time, pending ...model.Operation) (bool, string) {
		snapshot := policy.Snapshot{ActiveByApp: map[string][]model.Operation{api.ID: pending}, ServicesByProject: map[string]map[string]model.App{web.ProjectID: {"api": {ID: "another-app-with-the-same-service-name"}}}, AppsByID: map[string]model.App{api.ID: api}}
		decision := snapshot.EvaluateDependencies(op, web, at)
		return decision.Reason == policy.Ready, decision.Failure
	}
	if ready, reason := claim(now); ready || reason != "" {
		t.Fatalf("old healthy release should wait, got %v %q", ready, reason)
	}
	if ready, reason := claim(now.Add(topology.GitHubDependencyWaitLimit)); ready || !strings.Contains(reason, "target") {
		t.Fatalf("abandoned revision should fail without claiming, got %v %q", ready, reason)
	}
	if ready, reason := claim(now, model.Operation{RequestedByID: op.RequestedByID, DesiredSource: source("api", "newer"), CreatedAt: now.Add(time.Second)}); ready || !strings.Contains(reason, "different commit") {
		t.Fatalf("superseded dependency should fail the old operation, got %v %q", ready, reason)
	}
	api.Source = source("api", "target")
	api.Status.CurrentReleaseReadyAt = nil
	if ready, reason := claim(now); ready || reason != "" {
		t.Fatalf("same commit without readiness proof should wait, got %v %q", ready, reason)
	}
	api.Status.CurrentReleaseReadyAt = &now
	if ready, reason := claim(now, model.Operation{RequestedByID: op.RequestedByID, DesiredSource: source("api", "target")}); ready || reason != "" {
		t.Fatalf("ongoing activation should wait, got %v %q", ready, reason)
	}
	if ready, reason := claim(now); !ready || reason != "" {
		t.Fatalf("ready target commit should release the queue, got %v %q", ready, reason)
	}
	op.RequestedByID = "manual-rebuild"
	op.DesiredSource.ComposeDependsOn = []string{"api"}
	api.Source = source("api", "old")
	if ready, reason := claim(now); !ready || reason != "" {
		t.Fatalf("manual rebuild should use the bound healthy app without requiring the same commit, got %v %q", ready, reason)
	}
	api.Status.CurrentReleaseReadyAt = nil
	if ready, reason := claim(now); ready || !strings.Contains(reason, "healthy replica") {
		t.Fatalf("manual rebuild should require readiness on the bound app, got %v %q", ready, reason)
	}
	op.RequestedByID = model.OperationRequestedByGitHubSyncController
	api.ProjectID = "not-the-same-project"
	if ready, reason := claim(now); ready || !strings.Contains(reason, "project") {
		t.Fatalf("an app moved to another project cannot satisfy the gate, got %v %q", ready, reason)
	}
}

type testRepository struct {
	ops          []model.Operation
	apps         []model.App
	writes       []string
	snapshotLost string
}

func (r *testRepository) ListActiveOperations() ([]model.Operation, error) {
	return slices.Clone(r.ops), nil
}
func (r *testRepository) ListAppsMetadataByIDs(ids []string) ([]model.App, error) {
	var out []model.App
	for _, app := range r.apps {
		if slices.Contains(ids, app.ID) {
			out = append(out, app)
		}
	}
	return out, nil
}
func (r *testRepository) ListAppsMetadataByProjectIDs(ids []string) ([]model.App, error) {
	var out []model.App
	for _, app := range r.apps {
		if slices.Contains(ids, app.ProjectID) {
			out = append(out, app)
		}
	}
	return out, nil
}
func (r *testRepository) consume(id string) (model.Operation, error) {
	i := slices.IndexFunc(r.ops, func(op model.Operation) bool { return op.ID == id })
	if i < 0 {
		return model.Operation{}, errors.New("unexpected write for missing operation")
	}
	op := r.ops[i]
	r.ops = slices.Delete(r.ops, i, i+1)
	return op, nil
}
func (r *testRepository) TryClaimPendingOperation(expected model.Operation) (model.Operation, bool, error) {
	id := expected.ID
	r.writes = append(r.writes, "claim:"+id)
	op, err := r.consume(id)
	return op, op.ID != r.snapshotLost && err == nil, err
}
func (r *testRepository) FailBeforeClaim(expected model.Operation, _ string) (model.Operation, bool, error) {
	id := expected.ID
	r.writes = append(r.writes, "fail:"+id)
	op, err := r.consume(id)
	return op, op.ID != r.snapshotLost && err == nil, err
}
func (r *testRepository) CancelSupersededDeploy(expected model.Operation, _ string) (bool, error) {
	id := expected.ID
	r.writes = append(r.writes, "cancel:"+id)
	_, err := r.consume(id)
	return err == nil, err
}

func pending(id, app, kind string) model.Operation {
	return model.Operation{ID: id, AppID: app, Type: kind, Status: model.OperationStatusPending}
}

func TestClaimRefreshesAfterConcurrentTransitionAndIsolatesLanes(t *testing.T) {
	r := &testRepository{ops: []model.Operation{pending("import", "first", model.OperationTypeImport), pending("gone", "second", model.OperationTypeDeploy), pending("ready", "third", model.OperationTypeDeploy)}, snapshotLost: "gone"}
	var q Queue
	var events []Event
	claimed, found, err := q.Claim(r, ForegroundActivate, nil, func(e Event) { events = append(events, e) })
	if err != nil || !found || claimed.ID != "ready" {
		t.Fatalf("claim = %q, %v, %v", claimed.ID, found, err)
	}
	if !slices.Equal(r.writes, []string{"claim:gone", "claim:ready"}) || len(events) != 1 || events[0].Kind != Claimed {
		t.Fatalf("writes=%v, events=%v", r.writes, events)
	}
	if !q.IsExecuting(claimed.ID) {
		t.Fatal("claimed operation must be registered as executing")
	}
	if q.ReserveAttempt(claimed) {
		t.Fatal("a running attempt must not be reserved twice")
	}
	if _, ok := q.ReserveRecovery(claimed.ID); ok {
		t.Fatal("recovery acquired a live attempt")
	}
	q.FinishAttempt(claimed)
	release, ok := q.ReserveRecovery(claimed.ID)
	testkit.Require(t, ok, "recovery cannot acquire a finished attempt")
	q.FinishAttempt(claimed)
	testkit.Require(t, q.IsExecuting(claimed.ID), "stale worker cleared recovery reservation")
	release()
	testkit.Require(t, q.ReserveAttempt(claimed), "worker cannot reserve attempt after recovery release")
	release()
	testkit.Require(t, q.IsExecuting(claimed.ID), "stale recovery cleared worker reservation")
}

func TestClaimCombinesDependencyAndDeletionRulesWithQueueWrites(t *testing.T) {
	r := &testRepository{ops: []model.Operation{pending("obsolete", "removed", model.OperationTypeDeploy), pending("blocked", "compose", model.OperationTypeDeploy), pending("delete", "removed", model.OperationTypeDelete)}, apps: []model.App{{ID: "compose", ProjectID: "same", Source: &model.AppSource{ComposeService: "web", ComposeDependsOn: []string{"db"}}}, {ID: "database", ProjectID: "other", Source: &model.AppSource{ComposeService: "db"}}}}
	var q Queue
	var kinds []EventKind
	claimed, found, err := q.Claim(r, ForegroundActivate, nil, func(e Event) { kinds = append(kinds, e.Kind) })
	if err != nil || !found || claimed.ID != "delete" {
		t.Fatalf("claim = %q, %v, %v", claimed.ID, found, err)
	}
	if !slices.Equal(r.writes, []string{"cancel:obsolete", "fail:blocked", "claim:delete"}) || !slices.Equal(kinds, []EventKind{Blocking, Failed, Claimed}) {
		t.Fatalf("writes=%v, events=%v", r.writes, kinds)
	}
}

func TestComposeHealthyDependencyRequiresCompletedReadinessDeployment(t *testing.T) {
	consumer := model.App{ID: "consumer", ProjectID: "project", Source: &model.AppSource{ComposeService: "web", ComposeDependsOn: []string{"api"}}}
	provider := model.App{ID: "provider", ProjectID: "project", Source: &model.AppSource{ComposeService: "api"}, Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1}}
	op := pending("activate", consumer.ID, model.OperationTypeDeploy)
	op.DesiredSource = model.CloneAppSource(consumer.Source)
	op.DesiredSpec = &model.AppSpec{ComposeRuntime: &model.AppComposeRuntime{HealthyServices: []string{"api"}}}
	check := func(active map[string][]model.Operation) (bool, string) {
		snapshot := policy.NewSnapshot(nil, []model.App{provider})
		snapshot.ActiveByApp = active
		decision := snapshot.EvaluateDependencies(op, consumer, time.Now())
		return decision.Reason == policy.Ready, decision.Failure
	}
	if ready, reason := check(nil); ready || reason == "" {
		t.Fatalf("unverified TCP-only provider admitted: ready=%v reason=%q", ready, reason)
	}
	provider.Spec.ComposeRuntime = &model.AppComposeRuntime{Readiness: &model.AppExecReadiness{Command: []string{"check"}, PeriodSeconds: 1, TimeoutSeconds: 1, FailureThreshold: 1}}
	if ready, reason := check(map[string][]model.Operation{provider.ID: {pending("rebuild", provider.ID, model.OperationTypeDeploy)}}); ready || reason != "" {
		t.Fatalf("accepted dependency with a pending rollout: ready=%v reason=%q", ready, reason)
	}
	if ready, reason := check(nil); !ready || reason != "" {
		t.Fatalf("healthy dependency not admitted: ready=%v reason=%q", ready, reason)
	}
	op.DesiredSource.ComposeDependsOn = nil
	if ready, reason := check(nil); !ready || reason != "" {
		t.Fatalf("removed dependency continued blocking: ready=%v reason=%q", ready, reason)
	}
}

func TestRetryBackoffAndDurableAttemptIdentity(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	op := pending("operation", "app", model.OperationTypeDeploy)
	op.UpdatedAt = now
	op.OperationWait = model.NewOperationWait(model.WaitImageReplication, op.Status, now)
	op.ResultMessage = "preparing replica"
	if op.RetryAt == nil {
		t.Fatal("missing retry deadline")
	}
	deadline := *op.RetryAt
	op.UpdatedAt = deadline.Add(-time.Nanosecond)
	repo := &testRepository{ops: []model.Operation{op}}
	var queue Queue
	claim := func(now time.Time) bool {
		t.Helper()
		_, ok, err := queue.Claim(repo, ForegroundActivate, func() time.Time { return now }, nil)
		testkit.NoErr(t, err)
		return ok
	}
	if claim(op.UpdatedAt) || len(repo.writes) != 0 {
		t.Fatal("attempted a write before the deadline", repo.writes)
	}
	if !claim(deadline) {
		t.Fatal("progress moved the retry deadline")
	}
	op.OperationWait = model.OperationWait{}
	op.ResultMessage = model.OperationResultDeployImageReplicationPending
	testkit.Require(t, policy.RetryReady(op, now), "ordinary pending operation should be immediately claimable")
	op.StartedAt = &now
	stored := now.Truncate(time.Microsecond).In(time.FixedZone("offset", 3600))
	testkit.Require(t, ExecutionKey(op) == ExecutionKey(model.Operation{StartedAt: &stored}), "persisting the claim changed its attempt identity")
}

func TestAppCPUResizeRestoresUseDedicatedWorkerLane(t *testing.T) {
	op := model.Operation{Type: model.OperationTypeAppCPUResize, RequestedByType: model.ActorTypeSystem, RequestedByID: "app-cpu-resize-reconcile"}
	for _, lane := range []Lane{ForegroundImport, ForegroundActivate, GitHubSyncImport, GitHubSyncActivate, CPURequestRestore} {
		testkit.Require(t, (policy.LaneFor(op) == lane) == (lane == CPURequestRestore), "restore consumed an unrelated worker", lane)
	}
	op.RequestedByType = model.ActorTypeAPIKey
	testkit.Require(t, policy.LaneFor(op) == ForegroundActivate, "user resize routed as background restore")
}

type heldRepository struct{ *testRepository }

func (r heldRepository) TryClaimPendingOperation(op model.Operation) (model.Operation, bool, error) {
	if op.ID == "held" {
		if len(r.writes) > 0 {
			return model.Operation{}, false, errors.New("retried an unchanged held row")
		}
		r.writes = append(r.writes, op.ID)
		return model.Operation{}, false, nil
	}
	return r.testRepository.TryClaimPendingOperation(op)
}
func TestSkippedLockDoesNotSpinOrStarveAnotherApp(t *testing.T) {
	r := heldRepository{&testRepository{ops: []model.Operation{pending("held", "a", model.OperationTypeDeploy), pending("ready", "b", model.OperationTypeDeploy)}}}
	var q Queue
	op, ok, err := q.Claim(r, ForegroundActivate, nil, nil)
	if err != nil || !ok || op.ID != "ready" {
		t.Fatalf("claim unrelated app after lock contention: got %q, %t, %v", op.ID, ok, err)
	}
}

func TestClaimCannotStealRecoveryOrConsumeItsRetry(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	resumed := pending("resume", "first", model.OperationTypeDeploy)
	resumed.OperationWait = model.NewOperationWait(model.WaitCanonicalHandoff, model.OperationStatusPending, now)
	another := pending("unrelated", "second", model.OperationTypeDeploy)
	repo := &testRepository{ops: []model.Operation{resumed, another}}
	var q Queue
	release, ok := q.ReserveRecovery(resumed.ID)
	if !ok {
		t.Fatal("could not reserve abandoned attempt")
	}
	clock := func() time.Time { return now }
	now = *resumed.RetryAt
	claimed, ok, err := q.Claim(repo, ForegroundActivate, clock, nil)
	if err != nil || !ok || claimed.ID != another.ID || len(repo.writes) != 1 {
		t.Fatalf("overwrote recovery ownership or blocked unrelated work: claimed=%s writes=%v err=%v", claimed.ID, repo.writes, err)
	}
	q.FinishAttempt(claimed)
	release()
	claimed, ok, err = q.Claim(repo, ForegroundActivate, clock, nil)
	if err != nil || !ok || claimed.ID != resumed.ID {
		t.Fatalf("expected original operation after recovery released: claimed=%s err=%v", claimed.ID, err)
	}
	release()
	if !q.IsExecuting(resumed.ID) {
		t.Fatal("late recovery reply cleared newer worker")
	}
}

type countedReads struct {
	*testRepository
	direct, project int
}

func (r *countedReads) ListAppsMetadataByIDs(ids []string) ([]model.App, error) {
	r.direct++
	return r.testRepository.ListAppsMetadataByIDs(ids)
}
func (r *countedReads) ListAppsMetadataByProjectIDs(ids []string) ([]model.App, error) {
	r.project++
	return r.testRepository.ListAppsMetadataByProjectIDs(ids)
}

func TestClaimPostponesDependencyReadsUntilOperationCanRun(t *testing.T) {
	now := time.Now().UTC()
	op := pending("deferred", "service", model.OperationTypeDeploy)
	op.OperationWait = model.NewOperationWait(model.WaitTrafficConfirmation, model.OperationStatusPending, now)
	repo := &countedReads{testRepository: &testRepository{ops: []model.Operation{op}, apps: []model.App{{ID: op.AppID, ProjectID: "project"}}}}
	var q Queue
	clock := func() time.Time { return now }
	if _, ok, err := q.Claim(repo, ForegroundActivate, clock, nil); ok || err != nil || repo.direct != 0 || repo.project != 0 || len(repo.writes) > 0 {
		t.Fatalf("waiting operation triggered reads or writes: direct=%d project=%d writes=%v err=%v", repo.direct, repo.project, repo.writes, err)
	}
	now = *op.RetryAt
	if claimed, ok, err := q.Claim(repo, ForegroundActivate, clock, nil); !ok || err != nil || claimed.ID != op.ID || repo.direct != 1 || repo.project != 0 {
		t.Fatalf("simple deployment should only read its own app: direct=%d project=%d writes=%v err=%v", repo.direct, repo.project, repo.writes, err)
	}
}
