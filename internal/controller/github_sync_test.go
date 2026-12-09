package controller

import (
	"context"
	"errors"
	"io"
	"log"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestSyncGitHubAppsQueuesImportWhenCommitChanges(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		BuildStrategy:    model.AppBuildStrategyStaticSite,
		CommitSHA:        "oldcommit",
		ImageNameSuffix:  "web",
		ComposeService:   "app",
		ComposeDependsOn: []string{"redis"},
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{GitHubSyncTimeout: time.Second},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected 1 queued operation, got %d", len(ops))
	op := ops[0]
	testkit.Requiref(t, op.Type == model.OperationTypeImport, "expected import operation, got %q", op.Type)
	testkit.Requiref(t, op.RequestedByID == model.OperationRequestedByGitHubSyncController, "expected requested by %q, got %q", model.OperationRequestedByGitHubSyncController, op.RequestedByID)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Requiref(t, op.DesiredSource.RepoBranch == "main", "expected branch main, got %q", op.DesiredSource.RepoBranch)
	testkit.Requiref(t, op.DesiredSource.CommitSHA == "newcommit", "expected queued source commit newcommit, got %q", op.DesiredSource.CommitSHA)
	testkit.Requiref(t, op.DesiredSource.ImageNameSuffix == "web", "expected queued image suffix web, got %q", op.DesiredSource.ImageNameSuffix)
	testkit.Requiref(t, op.DesiredSource.ComposeService == "app", "expected queued compose service app, got %q", op.DesiredSource.ComposeService)
	testkit.Requiref(t, !(len(op.DesiredSource.ComposeDependsOn) != 1 || op.DesiredSource.ComposeDependsOn[0] != "redis"), "expected queued compose dependencies [redis], got %v", op.DesiredSource.ComposeDependsOn)

	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Status.Phase == "importing", "expected app phase importing, got %q", app.Status.Phase)
}

func TestSyncGitHubAppsBacksOffAndSuspendsDiscoveryFailures(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	now := time.Date(2026, 6, 30, 1, 0, 0, 0, time.UTC)
	attempts := 0
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:             time.Second,
			GitHubSyncCheckRetryBaseDelay: 5 * time.Minute,
			GitHubSyncCheckRetryMaxDelay:  30 * time.Minute,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			attempts++
			return "", "", errors.New("git ls-remote HEAD: exit status 128: fatal: could not read Username for 'https://github.com': terminal prompts disabled")
		},
		now: func() time.Time {
			return now
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	testkit.Requiref(t, attempts == 1, "expected one upstream check, got %d", attempts)
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	if app.Status.SourceSync == nil || app.Status.SourceSync.Phase != model.AppSourceSyncPhaseDegraded {
		t.Fatalf("expected degraded source sync status, got %#v", app.Status.SourceSync)
	}
	testkit.Requiref(t, !(app.Status.SourceSync.ConsecutiveFailures != 1 || app.Status.SourceSync.LastErrorCode != "auth_required" || !app.Status.SourceSync.NeedsUserAction), "unexpected first failure status: %#v", app.Status.SourceSync)
	firstNextCheck := app.Status.SourceSync.NextCheckAt
	if firstNextCheck == nil || !firstNextCheck.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("expected first next check at %s, got %#v", now.Add(5*time.Minute), firstNextCheck)
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	testkit.Requiref(t, attempts == 1, "expected backoff to skip upstream check, got %d attempts", attempts)

	now = firstNextCheck.Add(time.Second)
	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	if attempts != 2 || app.Status.SourceSync == nil || app.Status.SourceSync.ConsecutiveFailures != 2 {
		t.Fatalf("expected second failure to be recorded, attempts=%d status=%#v", attempts, app.Status.SourceSync)
	}
	secondNextCheck := app.Status.SourceSync.NextCheckAt
	if secondNextCheck == nil || !secondNextCheck.Equal(now.Add(10*time.Minute)) {
		t.Fatalf("expected second next check at %s, got %#v", now.Add(10*time.Minute), secondNextCheck)
	}

	now = secondNextCheck.Add(time.Second)
	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	if attempts != 3 || app.Status.SourceSync == nil || app.Status.SourceSync.Phase != model.AppSourceSyncPhaseSuspended {
		t.Fatalf("expected source sync to suspend, attempts=%d status=%#v", attempts, app.Status.SourceSync)
	}
	if app.Status.SourceSync.NextCheckAt != nil || app.Status.SourceSync.SuspendedAt == nil {
		t.Fatalf("expected suspended status without next check, got %#v", app.Status.SourceSync)
	}

	now = now.Add(24 * time.Hour)
	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	testkit.Requiref(t, attempts == 3, "expected suspended app to skip upstream checks, got %d attempts", attempts)
	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 0, "expected discovery failures to avoid creating operations, got %d", len(ops))

	originSource := model.AppOriginSource(app)
	testkit.Require(t, originSource != nil, "expected app origin source")
	app, err = stateStore.UpdateAppOriginSource(app.ID, *originSource)
	mustNoErr(t, err)
	if app.Status.SourceSync != nil {
		t.Fatalf("expected source rebind to clear sync status, got %#v", app.Status.SourceSync)
	}
}

func TestSyncGitHubAppsRecordsDiscoveryRecovery(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	failedAt := time.Date(2026, 6, 30, 1, 0, 0, 0, time.UTC)
	nextCheckAt := failedAt.Add(5 * time.Minute)
	if _, err := stateStore.UpdateAppSourceSyncStatus(app.ID, &model.AppSourceSyncStatus{
		Provider:            model.AppSourceSyncProviderGitHub,
		Phase:               model.AppSourceSyncPhaseDegraded,
		ConsecutiveFailures: 1,
		LastCheckedAt:       &failedAt,
		LastErrorAt:         &failedAt,
		LastErrorCode:       "network",
		LastErrorMessage:    "temporary network failure",
		NextCheckAt:         &nextCheckAt,
	}); err != nil {
		t.Fatalf("seed source sync status: %v", err)
	}

	now := nextCheckAt.Add(time.Second)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:             time.Second,
			GitHubSyncCheckRetryBaseDelay: 5 * time.Minute,
			GitHubSyncCheckRetryMaxDelay:  30 * time.Minute,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "oldcommit", "main", nil
		},
		now: func() time.Time {
			return now
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	if app.Status.SourceSync == nil || app.Status.SourceSync.Phase != model.AppSourceSyncPhaseOK {
		t.Fatalf("expected recovered source sync status, got %#v", app.Status.SourceSync)
	}
	if app.Status.SourceSync.ConsecutiveFailures != 0 || app.Status.SourceSync.LastErrorAt != nil || app.Status.SourceSync.NextCheckAt != nil {
		t.Fatalf("expected recovery to clear failure fields, got %#v", app.Status.SourceSync)
	}
	if app.Status.SourceSync.LastSuccessAt == nil || !app.Status.SourceSync.LastSuccessAt.Equal(now) {
		t.Fatalf("expected last success at %s, got %#v", now, app.Status.SourceSync.LastSuccessAt)
	}
}

func TestSyncGitHubAppsQueuesImportWhenCurrentRuntimeIsHiddenInternalShared(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	runtimeOwner := mustCreateTenant(t, stateStore, "Runtime Owner")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	_, nodeSecret, err := stateStore.CreateNodeKey(runtimeOwner.ID, "worker")
	mustNoErr(t, err)
	_, hiddenRuntime, err := stateStore.BootstrapClusterNode(
		nodeSecret,
		"worker",
		"https://worker.example.com",
		map[string]string{"region": "test"},
		"worker-a",
		"worker-a-fingerprint",
	)
	mustNoErr(t, err)
	hiddenRuntime, err = stateStore.SetRuntimePoolMode(hiddenRuntime.ID, model.RuntimePoolModeInternalShared)
	mustNoErr(t, err)
	visible, err := stateStore.RuntimeVisibleToTenant(hiddenRuntime.ID, tenant.ID, false)
	mustNoErr(t, err)
	testkit.Require(t, visible, "expected internal runtime to be visible to every app tenant")

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	liveSpec := app.Spec
	liveSpec.RuntimeID = hiddenRuntime.ID
	app, err = stateStore.SyncObservedManagedAppBaseline(app.ID, liveSpec, app.Source)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.RuntimeID == hiddenRuntime.ID, "expected app runtime %q, got %q", hiddenRuntime.ID, app.Spec.RuntimeID)

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{GitHubSyncTimeout: time.Second},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected 1 queued operation, got %d", len(ops))
	op := ops[0]
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
	testkit.Requiref(t, op.DesiredSpec.RuntimeID == hiddenRuntime.ID, "expected queued import to preserve runtime %q, got %q", hiddenRuntime.ID, op.DesiredSpec.RuntimeID)
	if op.DesiredSource == nil || op.DesiredSource.CommitSHA != "newcommit" {
		t.Fatalf("expected queued source commit newcommit, got %#v", op.DesiredSource)
	}
}

func TestSyncGitHubAppsSkipsAppsWithInFlightOperations(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	spec.Image = "registry.example.com/demo:git-current"
	if _, err := stateStore.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &spec,
	}); err != nil {
		t.Fatalf("create deploy operation: %v", err)
	}

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{GitHubSyncTimeout: time.Second},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected existing operation only, got %d operations", len(ops))
}

func TestSyncGitHubAppsSkipsCommitThatAlreadyFailed(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	source.CommitSHA = "newcommit"
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeImport,
		RequestedByType: model.ActorTypeBootstrap,
		RequestedByID:   model.OperationRequestedByGitHubSyncController,
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim failed github sync import: %v", err)
	} else if !found {
		t.Fatal("expected failed github sync import")
	}
	op, err = stateStore.FailOperation(op.ID, "build failed")
	mustNoErr(t, err)

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:        time.Second,
			GitHubSyncRetryBaseDelay: 5 * time.Minute,
			GitHubSyncRetryMaxDelay:  time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
		now: func() time.Time {
			return op.UpdatedAt.Add(4 * time.Minute)
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 1, "expected no extra retry for already-failed commit, got %d operations", len(ops))
}

func TestSyncGitHubAppsRetriesFailedCommitAfterBackoff(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	source.CommitSHA = "newcommit"
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeImport,
		RequestedByType: model.ActorTypeBootstrap,
		RequestedByID:   model.OperationRequestedByGitHubSyncController,
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim failed github sync import: %v", err)
	} else if !found {
		t.Fatal("expected failed github sync import")
	}
	op, err = stateStore.FailOperation(op.ID, "build failed")
	mustNoErr(t, err)

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:        time.Second,
			GitHubSyncRetryBaseDelay: 5 * time.Minute,
			GitHubSyncRetryMaxDelay:  time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
		now: func() time.Time {
			return op.UpdatedAt.Add(6 * time.Minute)
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 2, "expected 1 retry operation after backoff, got %d operations", len(ops))
	retry := ops[1]
	if retry.DesiredSource == nil || retry.DesiredSource.CommitSHA != "newcommit" {
		t.Fatalf("expected retry for commit newcommit, got %#v", retry.DesiredSource)
	}
}

func TestSyncGitHubAppsRetriesTransientControlPlaneFailureQuickly(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	source.CommitSHA = "newcommit"
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeBootstrap,
		RequestedByID:   model.OperationRequestedByGitHubSyncController,
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim failed github sync deploy: %v", err)
	} else if !found {
		t.Fatal("expected failed github sync deploy")
	}
	op, err = stateStore.FailOperation(op.ID, "apply managed app desired state app_123: check active app operations: iterate operations by app: context deadline exceeded")
	mustNoErr(t, err)

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:        time.Second,
			GitHubSyncRetryBaseDelay: 5 * time.Minute,
			GitHubSyncRetryMaxDelay:  time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
		now: func() time.Time {
			return op.UpdatedAt.Add(45 * time.Second)
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 2, "expected transient control-plane failure retry, got %d operations", len(ops))
	retry := ops[1]
	if retry.DesiredSource == nil || retry.DesiredSource.CommitSHA != "newcommit" {
		t.Fatalf("expected retry for commit newcommit, got %#v", retry.DesiredSource)
	}
}

func TestSyncGitHubAppsSkipsDeletedTombstoneAfterLaterFailure(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:            model.AppSourceTypeGitHubPublic,
		RepoURL:         "https://github.com/example/demo",
		RepoBranch:      "main",
		BuildStrategy:   model.AppBuildStrategyStaticSite,
		CommitSHA:       "oldcommit",
		ImageNameSuffix: "web",
		ComposeService:  "app",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	deleteOp, err := stateStore.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim delete operation: %v", err)
	} else if !found {
		t.Fatal("expected delete operation")
	}
	if _, err := stateStore.CompleteManagedOperation(deleteOp.ID, "/tmp/demo-delete.yaml", "deleted"); err != nil {
		t.Fatalf("complete delete operation: %v", err)
	}

	deploySpec := model.AppSpec{
		Image:     "registry.example.com/demo:git-next",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	deploySource := model.AppSource{
		Type:            model.AppSourceTypeGitHubPublic,
		RepoURL:         "https://github.com/example/demo",
		RepoBranch:      "main",
		BuildStrategy:   model.AppBuildStrategyStaticSite,
		CommitSHA:       "newcommit",
		ImageNameSuffix: "web",
		ComposeService:  "app",
	}
	failedDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &deploySpec,
		DesiredSource: &deploySource,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy on tombstone: %v", err)
	} else if !found {
		t.Fatal("expected deploy on tombstone")
	}
	if _, err := stateStore.FailOperation(failedDeploy.ID, "registry missing"); err != nil {
		t.Fatalf("fail deploy on tombstone: %v", err)
	}

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{GitHubSyncTimeout: time.Second},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "latestcommit", "main", nil
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 2, "expected sync to skip deleted tombstone, got %d operations", len(ops))
}

func TestSyncGitHubAppsBacksOffRepeatedFailuresForSameCommit(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	source.CommitSHA = "newcommit"
	op1, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeImport,
		RequestedByType: model.ActorTypeBootstrap,
		RequestedByID:   model.OperationRequestedByGitHubSyncController,
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim first failed github sync import: %v", err)
	} else if !found {
		t.Fatal("expected first failed github sync import")
	}
	if _, err := stateStore.FailOperation(op1.ID, "builder unavailable"); err != nil {
		t.Fatalf("fail first github sync import: %v", err)
	}

	op2, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeImport,
		RequestedByType: model.ActorTypeBootstrap,
		RequestedByID:   model.OperationRequestedByGitHubSyncController,
		AppID:           app.ID,
		DesiredSpec:     &spec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim second failed github sync import: %v", err)
	} else if !found {
		t.Fatal("expected second failed github sync import")
	}
	op2, err = stateStore.FailOperation(op2.ID, "builder unavailable")
	mustNoErr(t, err)

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:        time.Second,
			GitHubSyncRetryBaseDelay: 5 * time.Minute,
			GitHubSyncRetryMaxDelay:  time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
		now: func() time.Time {
			return op2.UpdatedAt.Add(9 * time.Minute)
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 2, "expected retry to remain backed off after two failures, got %d operations", len(ops))
}

func TestSyncGitHubAppsStopsAfterThreeAutomaticFailuresForSameCommit(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.example.com/demo:git-old",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	source.CommitSHA = "newcommit"

	var failedOp model.Operation
	for attempt := 0; attempt < 3; attempt++ {
		failedOp, err = stateStore.CreateOperation(model.Operation{
			TenantID:        tenant.ID,
			Type:            model.OperationTypeImport,
			RequestedByType: model.ActorTypeBootstrap,
			RequestedByID:   model.OperationRequestedByGitHubSyncController,
			AppID:           app.ID,
			DesiredSpec:     &spec,
			DesiredSource:   &source,
		})
		mustNoErr(t, err)
		if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
			t.Fatalf("claim failed github sync import %d: %v", attempt+1, err)
		} else if !found {
			t.Fatalf("expected failed github sync import %d", attempt+1)
		}
		failedOp, err = stateStore.FailOperation(failedOp.ID, "builder unavailable")
		mustNoErr(t, err)
	}

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:        time.Second,
			GitHubSyncRetryBaseDelay: 5 * time.Minute,
			GitHubSyncRetryMaxDelay:  time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
		now: func() time.Time {
			return failedOp.UpdatedAt.Add(25 * time.Minute)
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 3, "expected automatic retries to stop after three failures, got %d operations", len(ops))
}

func TestSyncGitHubAppsManualRebuildResetsAutomaticFailureBudget(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image: "registry.example.com/demo:git-old",
		Env: map[string]string{
			"STATE_PATH":             "/data/state.json",
			"TELEGRAM_DELIVERY_MODE": "auto",
		},
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		PersistentStorage: &model.AppPersistentStorageSpec{
			StorageSize: "256Mi",
			Mounts: []model.AppPersistentStorageMount{
				{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
			},
		},
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
		CommitSHA:     "oldcommit",
	}, model.AppRoute{
		Hostname:    "demo.example.com",
		BaseDomain:  "example.com",
		PublicURL:   "https://demo.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	spec := app.Spec
	source := *app.Source
	source.CommitSHA = "newcommit"

	for attempt := 0; attempt < 3; attempt++ {
		autoOp, err := stateStore.CreateOperation(model.Operation{
			TenantID:        tenant.ID,
			Type:            model.OperationTypeImport,
			RequestedByType: model.ActorTypeBootstrap,
			RequestedByID:   model.OperationRequestedByGitHubSyncController,
			AppID:           app.ID,
			DesiredSpec:     &spec,
			DesiredSource:   &source,
		})
		mustNoErr(t, err)
		if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
			t.Fatalf("claim failed github sync import %d: %v", attempt+1, err)
		} else if !found {
			t.Fatalf("expected failed github sync import %d", attempt+1)
		}
		if _, err := stateStore.FailOperation(autoOp.ID, "builder unavailable"); err != nil {
			t.Fatalf("fail github sync import %d: %v", attempt+1, err)
		}
	}

	manualSpec := spec
	manualSpec.Env = map[string]string{
		"TELEGRAM_DELIVERY_MODE": "webhook",
	}
	manualSpec.PersistentStorage = nil
	manualOp, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeImport,
		RequestedByType: model.ActorTypeAPIKey,
		RequestedByID:   "test-key",
		AppID:           app.ID,
		DesiredSpec:     &manualSpec,
		DesiredSource:   &source,
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim manual import: %v", err)
	} else if !found {
		t.Fatal("expected manual import")
	}
	manualOp, err = stateStore.FailOperation(manualOp.ID, "manual retry failed")
	mustNoErr(t, err)

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			GitHubSyncTimeout:        time.Second,
			GitHubSyncRetryBaseDelay: 5 * time.Minute,
			GitHubSyncRetryMaxDelay:  time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) {
			return "newcommit", "main", nil
		},
		now: func() time.Time {
			return manualOp.UpdatedAt.Add(time.Second)
		},
	}

	mustNoErr(t, svc.syncGitHubApps(context.Background()))

	ops, err := stateStore.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 5, "expected manual retry to re-arm automatic retries, got %d operations", len(ops))
	retry := ops[4]
	testkit.Requiref(t, retry.RequestedByID == model.OperationRequestedByGitHubSyncController, "expected re-armed retry to be requested by %q, got %q", model.OperationRequestedByGitHubSyncController, retry.RequestedByID)
	if retry.DesiredSource == nil || retry.DesiredSource.CommitSHA != "newcommit" {
		t.Fatalf("expected re-armed retry for commit newcommit, got %#v", retry.DesiredSource)
	}
	testkit.Require(t, retry.DesiredSpec != nil, "expected retry desired spec")
	if retry.DesiredSpec.PersistentStorage != nil {
		t.Fatalf("expected retry to preserve manual storage removal, got %+v", retry.DesiredSpec.PersistentStorage)
	}
	if _, ok := retry.DesiredSpec.Env["STATE_PATH"]; ok {
		t.Fatalf("expected retry to preserve manual env removal, got %+v", retry.DesiredSpec.Env)
	}
	if got := retry.DesiredSpec.Env["TELEGRAM_DELIVERY_MODE"]; got != "webhook" {
		t.Fatalf("expected retry to use manual env baseline, got %q in %+v", got, retry.DesiredSpec.Env)
	}
}

func TestDeploymentRolloutReadyRequiresOldReplicasToTerminate(t *testing.T) {
	t.Parallel()

	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 3
	deployment.Status.ObservedGeneration = 3
	deployment.Status.Replicas = 2
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1

	ready, message, err := deploymentRolloutReady(deployment, true, 1, "demo", "", "")
	mustNoErr(t, err)
	testkit.Require(t, !ready, "expected rollout to wait while old replicas still exist")
	testkit.Require(t, message != "", "expected wait message while old replicas terminate")
}

func TestDeploymentRolloutReadyReportsFailureCondition(t *testing.T) {
	t.Parallel()

	deployment := kubeDeployment{}
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Conditions = []runtime.ManagedAppCondition{
		{
			Type:    "ReplicaFailure",
			Status:  "True",
			Reason:  "FailedCreate",
			Message: "quota exceeded",
		},
	}

	if _, _, err := deploymentRolloutReady(deployment, true, 1, "demo", "", ""); err == nil {
		t.Fatal("expected rollout failure condition to surface as error")
	}
}
