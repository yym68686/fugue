package controller

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestExecuteManagedDeployOperationSkipsStaleSnapshotAfterNewerDeploy(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Stale Deploy")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	const (
		pushBase = "registry.push.example"
		pullBase = "registry.pull.example"
	)
	oldSource := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, CommitSHA: "oldcommit", ResolvedImageRef: pushBase + "/fugue-apps/demo:git-old"}
	oldSpec := model.AppSpec{Image: pullBase + "/fugue-apps/demo:git-old", Ports: []int{8080}, Replicas: 2, RuntimeID: "runtime_managed_shared"}
	app := testkit.Must(stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", oldSpec, oldSource))(t)
	newSource := oldSource
	newSource.CommitSHA = "newcommit"
	newSource.ResolvedImageRef = pushBase + "/fugue-apps/demo:git-new"
	newSpec := oldSpec
	newSpec.Image = pullBase + "/fugue-apps/demo:git-new"
	newDeploy := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: app.ID, DesiredSpec: &newSpec, DesiredSource: &newSource, DesiredOriginSource: &newSource}))(t)
	if _, found, err := queuetest.Start(stateStore.OperationQueue(), newDeploy); err != nil {
		t.Fatalf("claim newer deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected newer deploy operation to be claimable")
	}
	staleSource := oldSource
	staleSpec := oldSpec
	staleDeploy := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeBootstrap, RequestedByID: "bootstrap-admin", AppID: app.ID, DesiredSpec: &staleSpec, DesiredSource: &staleSource, DesiredOriginSource: &staleSource}))(t)
	testkit.NoErr(t, testkit.Err(storetest.Complete(stateStore, newDeploy.ID, "/tmp/new.yaml", "new deployed")), "complete newer deploy operation")
	claimedStale, found := testkit.Must2(queuetest.Start(stateStore.OperationQueue(), staleDeploy))(t)
	testkit.Require(t, found, "expected stale deploy operation to be claimable")
	svc := &Service{
		Store:            stateStore,
		Renderer:         runtime.Renderer{BaseDir: t.TempDir()},
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: pushBase,
		registryPullBase: pullBase,
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			t.Fatalf("stale deploy should not inspect image %q", imageRef)
			return false, nil, nil
		},
	}
	mustNoErr(t, svc.executeManagedOperation(context.Background(), claimedStale))
	gotApp := testkit.Must(stateStore.GetApp(app.ID))(t)
	testkit.Requiref(t, gotApp.Spec.Image == newSpec.Image, "expected app image to remain %q, got %q", newSpec.Image, gotApp.Spec.Image)
	if build := model.AppBuildSource(gotApp); build == nil || build.CommitSHA != newSource.CommitSHA {
		t.Fatalf("expected build source commit %q, got %+v", newSource.CommitSHA, build)
	}
	if origin := model.AppOriginSource(gotApp); origin == nil || origin.CommitSHA != newSource.CommitSHA {
		t.Fatalf("expected origin source commit %q, got %+v", newSource.CommitSHA, origin)
	}
	gotStale := testkit.Must(stateStore.GetOperation(staleDeploy.ID))(t)
	testkit.Requiref(t, gotStale.Status == model.OperationStatusCompleted, "expected stale operation completed, got %q", gotStale.Status)
	testkit.Requiref(t, strings.Contains(gotStale.ResultMessage, "skipped"), "expected stale operation skip message, got %q", gotStale.ResultMessage)
}

func TestIdenticalDeployStillNeedsItsFirstRelease(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Initial release")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	spec := model.AppSpec{Image: "registry.example/demo:one", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "demo", "", spec))(t)
	op := testkit.Must(stateStore.CreateDeployOperationFromBaseline(model.Operation{
		TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeBootstrap, RequestedByID: "test", DesiredSpec: &app.Spec,
	}, app.Spec))(t)
	claimed, found := testkit.Must2(queuetest.Start(stateStore.OperationQueue(), op))(t)
	testkit.Require(t, found, "expected deploy to be claimable")
	svc := &Service{Store: stateStore}
	svc.Config.KubectlApply = true
	ready := time.Now().UTC()
	for _, tc := range []struct {
		name   string
		status model.AppStatus
	}{
		{"new app", app.Status},
		{"prior completion without a release", model.AppStatus{Phase: "deployed", CurrentRuntimeID: spec.RuntimeID, CurrentReplicas: 1}},
		{"release has no running replicas", model.AppStatus{CurrentReleaseReadyAt: &ready}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := app
			current.Status = tc.status
			testkit.Require(t, deployOperationDesiredStateMatchesApp(claimed, current), "test must exercise equal specs")
			skipped := testkit.Must(svc.completeStaleDeployOperationIfNeeded(t.Context(), claimed, current))(t)
			testkit.Require(t, !skipped, "must continue into workload reconciliation")
			got := testkit.Must(stateStore.GetOperation(op.ID))(t)
			testkit.Requiref(t, got.Status == model.OperationStatusRunning, "operation advanced without runtime evidence: %s", got.Status)
		})
	}
}

func TestExecuteManagedDeployOperationSkipsNoopDesiredStateWithoutRender(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Noop Deploy")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, CommitSHA: "currentcommit", ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-current"}
	spec := model.AppSpec{Image: "registry.pull.example/fugue-apps/demo:git-current", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}
	app := testkit.Must(stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", spec, source))(t)
	ready := time.Now().UTC()
	mustNoErr(t, stateStore.SyncManagedAppObservedStatus(app.ID, "ready", spec.Replicas, "", &ready, &ready, nil))
	op := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeBootstrap, RequestedByID: "test-noop", AppID: app.ID, DesiredSpec: &spec, DesiredSource: &source, DesiredOriginSource: &source}))(t)
	claimed, found := testkit.Must2(queuetest.Start(stateStore.OperationQueue(), op))(t)
	testkit.Require(t, found, "expected no-op deploy operation to be claimable")
	renderFile := filepath.Join(t.TempDir(), "render-base-file")
	mustNoErr(t, os.WriteFile(renderFile, []byte("not a directory"), 0o644))
	svc := &Service{
		Store:    stateStore,
		Renderer: runtime.Renderer{BaseDir: renderFile},
		Logger:   log.New(io.Discard, "", 0),
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			t.Fatalf("no-op deploy should not inspect image %q", imageRef)
			return false, nil, nil
		},
	}
	svc.Config.KubectlApply = true
	mustNoErr(t, svc.executeManagedOperation(context.Background(), claimed))
	completed := testkit.Must(stateStore.GetOperation(op.ID))(t)
	testkit.Requiref(t, completed.Status == model.OperationStatusCompleted, "expected no-op operation completed, got %q", completed.Status)
	testkit.Requiref(t, strings.Contains(completed.ResultMessage, "desired state is already current"), "expected no-op skip message, got %q", completed.ResultMessage)
	gotApp := testkit.Must(stateStore.GetApp(app.ID))(t)
	testkit.Requiref(t, !(gotApp.Spec.Image != spec.Image || gotApp.Spec.Replicas != spec.Replicas), "expected app spec to stay current, got %+v", gotApp.Spec)
}

func TestDeployOperationDesiredStateDoesNotMatchRestartOnlyChange(t *testing.T) {
	t.Parallel()
	current := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RestartToken: "restart-old"}}
	desired := current.Spec
	desired.RestartToken = "restart-new"
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired}
	testkit.Require(t, !deployOperationDesiredStateMatchesApp(op, current), "restart-only deploy must not be treated as no-op")
}

func TestRightSizingDowntimeFailSafeRefusesOnlySystemRightSizing(t *testing.T) {
	t.Parallel()
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec:     model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml"}}}},
	}
	svc := &Service{Renderer: runtime.Renderer{BaseDir: t.TempDir()}, Logger: log.New(io.Discard, "", 0)}
	rightSizingOp := model.Operation{ID: "op_right_sizing", TenantID: app.TenantID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByRightSizingDownscale, AppID: app.ID, DesiredSpec: &app.Spec}
	app.Spec.PersistentStorage.StorageClassName = model.AppStorageClassFugueLonghornRWO
	testkit.ErrContains(t, svc.refuseRightSizingDowntimeIfNeeded(context.Background(), rightSizingOp, app, runtime.SchedulingConstraints{}, nil), "requires in-place resource changes", "automatic right-sizing must not use a rolling deploy on a same-node RWO claim")
	regressedDeployment := map[string]any{"metadata": map[string]any{"annotations": map[string]string{"fugue.io/downtime-class": "downtime-required", "fugue.io/rollout-mode": "isolated-singleton"}}, "spec": map[string]any{"strategy": map[string]any{"type": "Recreate"}}}
	if decision := rightSizingDeploymentDowntimeDecision(app, regressedDeployment); !decision.refused {
		t.Fatalf("right-sizing fail-safe must still reject any regressed serving deployment that renders Recreate: %+v", decision)
	}
	manualOp := rightSizingOp
	manualOp.ID = "op_manual"
	manualOp.RequestedByType = model.ActorTypeAPIKey
	manualOp.RequestedByID = "user-key"
	mustNoErr(t, svc.refuseRightSizingDowntimeIfNeeded(context.Background(), manualOp, app, runtime.SchedulingConstraints{}, nil))
}
