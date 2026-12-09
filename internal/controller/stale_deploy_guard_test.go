package controller

import (
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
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
	oldSource := model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		CommitSHA:        "oldcommit",
		ResolvedImageRef: pushBase + "/fugue-apps/demo:git-old",
	}
	oldSpec := model.AppSpec{
		Image:     pullBase + "/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  2,
		RuntimeID: "runtime_managed_shared",
	}
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", oldSpec, oldSource)
	mustNoErr(t, err)

	newSource := oldSource
	newSource.CommitSHA = "newcommit"
	newSource.ResolvedImageRef = pushBase + "/fugue-apps/demo:git-new"
	newSpec := oldSpec
	newSpec.Image = pullBase + "/fugue-apps/demo:git-new"
	newDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:            tenant.ID,
		Type:                model.OperationTypeDeploy,
		RequestedByType:     model.ActorTypeBootstrap,
		RequestedByID:       model.OperationRequestedByGitHubSyncController,
		AppID:               app.ID,
		DesiredSpec:         &newSpec,
		DesiredSource:       &newSource,
		DesiredOriginSource: &newSource,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.TryClaimPendingOperation(newDeploy.ID); err != nil {
		t.Fatalf("claim newer deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected newer deploy operation to be claimable")
	}

	staleSource := oldSource
	staleSpec := oldSpec
	staleDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:            tenant.ID,
		Type:                model.OperationTypeDeploy,
		RequestedByType:     model.ActorTypeBootstrap,
		RequestedByID:       "bootstrap-admin",
		AppID:               app.ID,
		DesiredSpec:         &staleSpec,
		DesiredSource:       &staleSource,
		DesiredOriginSource: &staleSource,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperation(newDeploy.ID, "/tmp/new.yaml", "new deployed"); err != nil {
		t.Fatalf("complete newer deploy operation: %v", err)
	}

	claimedStale, found, err := stateStore.TryClaimPendingOperation(staleDeploy.ID)
	mustNoErr(t, err)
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

	gotApp, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotApp.Spec.Image == newSpec.Image, "expected app image to remain %q, got %q", newSpec.Image, gotApp.Spec.Image)
	if build := model.AppBuildSource(gotApp); build == nil || build.CommitSHA != newSource.CommitSHA {
		t.Fatalf("expected build source commit %q, got %+v", newSource.CommitSHA, build)
	}
	if origin := model.AppOriginSource(gotApp); origin == nil || origin.CommitSHA != newSource.CommitSHA {
		t.Fatalf("expected origin source commit %q, got %+v", newSource.CommitSHA, origin)
	}

	gotStale, err := stateStore.GetOperation(staleDeploy.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotStale.Status == model.OperationStatusCompleted, "expected stale operation completed, got %q", gotStale.Status)
	testkit.Requiref(t, strings.Contains(gotStale.ResultMessage, "skipped"), "expected stale operation skip message, got %q", gotStale.ResultMessage)
}

func TestExecuteManagedDeployOperationSkipsNoopDesiredStateWithoutRender(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Noop Deploy")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	source := model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		CommitSHA:        "currentcommit",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-current",
	}
	spec := model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-current",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "demo", "", spec, source)
	mustNoErr(t, err)
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:            tenant.ID,
		Type:                model.OperationTypeDeploy,
		RequestedByType:     model.ActorTypeBootstrap,
		RequestedByID:       "test-noop",
		AppID:               app.ID,
		DesiredSpec:         &spec,
		DesiredSource:       &source,
		DesiredOriginSource: &source,
	})
	mustNoErr(t, err)
	claimed, found, err := stateStore.TryClaimPendingOperation(op.ID)
	mustNoErr(t, err)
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
	mustNoErr(t, svc.executeManagedOperation(context.Background(), claimed))
	completed, err := stateStore.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, completed.Status == model.OperationStatusCompleted, "expected no-op operation completed, got %q", completed.Status)
	testkit.Requiref(t, strings.Contains(completed.ResultMessage, "desired state is already current"), "expected no-op skip message, got %q", completed.ResultMessage)
	gotApp, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(gotApp.Spec.Image != spec.Image || gotApp.Spec.Replicas != spec.Replicas), "expected app spec to stay current, got %+v", gotApp.Spec)
}

func TestDeployOperationDesiredStateDoesNotMatchRestartOnlyChange(t *testing.T) {
	t.Parallel()

	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:        "ghcr.io/example/demo:latest",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart-old",
		},
	}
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
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeMovableRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml"},
				},
			},
		},
	}
	svc := &Service{
		Renderer: runtime.Renderer{BaseDir: t.TempDir()},
		Logger:   log.New(io.Discard, "", 0),
	}
	rightSizingOp := model.Operation{
		ID:              "op_right_sizing",
		TenantID:        app.TenantID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByRightSizingDownscale,
		AppID:           app.ID,
		DesiredSpec:     &app.Spec,
	}
	app.Spec.PersistentStorage.StorageClassName = model.AppStorageClassFugueLonghornRWO
	if err := svc.refuseRightSizingDowntimeIfNeeded(context.Background(), rightSizingOp, app, runtime.SchedulingConstraints{}, nil); err == nil || !strings.Contains(err.Error(), "requires in-place resource changes") {
		t.Fatalf("automatic right-sizing must not use a rolling deploy on a same-node RWO claim: %v", err)
	}
	regressedDeployment := map[string]any{
		"metadata": map[string]any{"annotations": map[string]string{
			"fugue.io/downtime-class": "downtime-required",
			"fugue.io/rollout-mode":   "isolated-singleton",
		}},
		"spec": map[string]any{"strategy": map[string]any{"type": "Recreate"}},
	}
	if decision := rightSizingDeploymentDowntimeDecision(app, regressedDeployment); !decision.refused {
		t.Fatalf("right-sizing fail-safe must still reject any regressed serving deployment that renders Recreate: %+v", decision)
	}
	manualOp := rightSizingOp
	manualOp.ID = "op_manual"
	manualOp.RequestedByType = model.ActorTypeAPIKey
	manualOp.RequestedByID = "user-key"
	mustNoErr(t, svc.refuseRightSizingDowntimeIfNeeded(context.Background(), manualOp, app, runtime.SchedulingConstraints{}, nil))
}
