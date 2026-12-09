package integration_test

import (
	"strconv"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func newQueueContractStore(t *testing.T, fixture string) *store.Store {
	t.Helper()
	s := store.New(testpostgres.Database(t, fixture))
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Init(); err != nil {
		t.Fatalf("init store: %v", err)
	}
	return s
}

func TestImageReplicationRetryDoesNotStarveLaterOperation(t *testing.T) {
	t.Parallel()
	stateStore := newQueueContractStore(t, "")
	tenant, err := stateStore.CreateTenant("Retry Fairness Tenant")
	testkit.NoErrf(t, err, "create tenant: %v", err)
	project, err := stateStore.CreateProject(tenant.ID, "retry-fairness", "")
	testkit.NoErrf(t, err, "create project: %v", err)
	firstApp, err := stateStore.CreateApp(tenant.ID, project.ID, "first", "", model.AppSpec{Image: "nginx:latest", Replicas: 1})
	testkit.NoErrf(t, err, "create first app: %v", err)
	secondApp, err := stateStore.CreateApp(tenant.ID, project.ID, "second", "", model.AppSpec{Image: "nginx:latest", Replicas: 1})
	testkit.NoErrf(t, err, "create second app: %v", err)
	first, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDelete, AppID: firstApp.ID})
	testkit.NoErrf(t, err, "create first operation: %v", err)
	var q operationqueue.Queue
	claimed, found, err := q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil)
	if err != nil || !found || claimed.ID != first.ID {
		t.Fatalf("claim first operation: found=%v op=%s err=%v", found, claimed.ID, err)
	}
	if _, err := stateStore.RequeueManagedOperation(first.ID, model.OperationResultDeployImageReplicationPending+": image is being replicated"); err != nil {
		t.Fatalf("requeue first operation: %v", err)
	}
	second, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDelete, AppID: secondApp.ID})
	testkit.NoErrf(t, err, "create second operation: %v", err)
	claimed, found, err = q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil)
	testkit.Requiref(t, !(err != nil || !found), "claim later operation: found=%v err=%v", found, err)
	if claimed.ID != second.ID {
		t.Fatalf("expected later operation %s while %s is backed off, got %s", second.ID, first.ID, claimed.ID)
	}
}

func TestForegroundActivateClaimsDependencyReadyDeployFirst(t *testing.T) {
	t.Parallel()

	stateStore := newQueueContractStore(t, "")

	tenant, err := stateStore.CreateTenant("Tenant")
	testkit.NoErrf(t, err, "create tenant: %v", err)
	project, err := stateStore.CreateProject(tenant.ID, "web", "")
	testkit.NoErrf(t, err, "create project: %v", err)

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-app", "", model.AppSpec{
		Image:     "registry.push.example/fugue-apps/demo-app:git-old",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo-app:old",
		ComposeService:   "app",
		ComposeDependsOn: []string{"redis"},
	}, model.AppRoute{})
	testkit.NoErrf(t, err, "create app service: %v", err)

	redis, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-redis", "", model.AppSpec{
		Image:     "registry.push.example/fugue-apps/demo-redis:git-old",
		Ports:     []int{6379},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:           model.AppSourceTypeDockerImage,
		ImageRef:       "redis:7-alpine",
		ComposeService: "redis",
	}, model.AppRoute{})
	testkit.NoErrf(t, err, "create redis service: %v", err)

	appSpec := app.Spec
	appSpec.Image = "registry.push.example/fugue-apps/demo-app:new"
	appSource := *app.Source
	appDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &appSpec,
		DesiredSource: &appSource,
	})
	testkit.NoErrf(t, err, "create app deploy: %v", err)

	redisSpec := redis.Spec
	redisSpec.Image = "registry.push.example/fugue-apps/demo-redis:new"
	redisSource := *redis.Source
	redisDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         redis.ID,
		DesiredSpec:   &redisSpec,
		DesiredSource: &redisSource,
	})
	testkit.NoErrf(t, err, "create redis deploy: %v", err)

	var q operationqueue.Queue

	claimed, found, err := q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil)
	testkit.NoErrf(t, err, "claim first deploy: %v", err)
	testkit.Require(t, found, "expected a deploy operation to be claimable")
	testkit.Requiref(t, claimed.ID == redisDeploy.ID, "expected dependency deploy %s to be claimed first, got %s", redisDeploy.ID, claimed.ID)

	if _, found, err := q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil); err != nil {
		t.Fatalf("claim blocked deploy while dependency running: %v", err)
	} else if found {
		t.Fatal("expected dependent deploy to stay blocked while dependency is running")
	}

	if _, err := stateStore.CompleteManagedOperation(redisDeploy.ID, "", "done"); err != nil {
		t.Fatalf("complete dependency deploy: %v", err)
	}

	claimed, found, err = q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil)
	testkit.NoErrf(t, err, "claim dependent deploy after dependency ready: %v", err)
	testkit.Require(t, found, "expected dependent deploy to become claimable")
	testkit.Requiref(t, claimed.ID == appDeploy.ID, "expected app deploy %s after dependency ready, got %s", appDeploy.ID, claimed.ID)
}

func TestForegroundActivateFailsDeployWithMissingComposeDependency(t *testing.T) {
	t.Parallel()

	stateStore := newQueueContractStore(t, "")

	tenant, err := stateStore.CreateTenant("Tenant")
	testkit.NoErrf(t, err, "create tenant: %v", err)
	project, err := stateStore.CreateProject(tenant.ID, "web", "")
	testkit.NoErrf(t, err, "create project: %v", err)

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-app", "", model.AppSpec{
		Image:     "registry.push.example/fugue-apps/demo-app:git-old",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo-app:old",
		ComposeService:   "app",
		ComposeDependsOn: []string{"redis"},
	}, model.AppRoute{})
	testkit.NoErrf(t, err, "create app service: %v", err)

	appSpec := app.Spec
	appSpec.Image = "registry.push.example/fugue-apps/demo-app:new"
	appSource := *app.Source
	appDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &appSpec,
		DesiredSource: &appSource,
	})
	testkit.NoErrf(t, err, "create app deploy: %v", err)

	var q operationqueue.Queue

	if _, found, err := q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil); err != nil {
		t.Fatalf("claim blocked deploy: %v", err)
	} else if found {
		t.Fatal("expected blocked deploy to fail instead of being claimed")
	}

	op, err := stateStore.GetOperation(appDeploy.ID)
	testkit.NoErrf(t, err, "get blocked deploy: %v", err)
	testkit.Requiref(t, op.Status == model.OperationStatusFailed, "expected blocked deploy status %q, got %q", model.OperationStatusFailed, op.Status)
	testkit.Requiref(t, strings.Contains(op.ErrorMessage, `compose dependency "redis"`), "expected compose dependency failure message, got %q", op.ErrorMessage)
}

func TestForegroundActivateCancelsBlockedComposeDeployAndClaimsQueuedDelete(t *testing.T) {
	t.Parallel()

	stateStore := newQueueContractStore(t, "")

	tenant, err := stateStore.CreateTenant("Tenant")
	testkit.NoErrf(t, err, "create tenant: %v", err)
	project, err := stateStore.CreateProject(tenant.ID, "web", "")
	testkit.NoErrf(t, err, "create project: %v", err)

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-app", "", model.AppSpec{
		Image:     "registry.push.example/fugue-apps/demo-app:git-old",
		Ports:     []int{3000},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo-app:old",
		ComposeService:   "app",
		ComposeDependsOn: []string{"redis"},
	}, model.AppRoute{})
	testkit.NoErrf(t, err, "create app service: %v", err)

	redis, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-redis", "", model.AppSpec{
		Image:     "registry.push.example/fugue-apps/demo-redis:git-old",
		Ports:     []int{6379},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:           model.AppSourceTypeDockerImage,
		ImageRef:       "redis:7-alpine",
		ComposeService: "redis",
	}, model.AppRoute{})
	testkit.NoErrf(t, err, "create redis service: %v", err)

	redisSpec := redis.Spec
	redisSource := *redis.Source
	redisImport, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeImport,
		AppID:         redis.ID,
		DesiredSpec:   &redisSpec,
		DesiredSource: &redisSource,
	})
	testkit.NoErrf(t, err, "create redis import: %v", err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim redis import: %v", err)
	} else if !found {
		t.Fatal("expected redis import to be claimed")
	}
	if _, err := stateStore.FailOperation(redisImport.ID, "resolve image digest: MANIFEST_UNKNOWN"); err != nil {
		t.Fatalf("fail redis import: %v", err)
	}

	appSpec := app.Spec
	appSpec.Image = "registry.push.example/fugue-apps/demo-app:new"
	appSource := *app.Source
	appDeploy, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &appSpec,
		DesiredSource: &appSource,
	})
	testkit.NoErrf(t, err, "create app deploy: %v", err)

	deleteOp, err := stateStore.CreateOperation(model.Operation{
		TenantID: tenant.ID,
		Type:     model.OperationTypeDelete,
		AppID:    app.ID,
	})
	testkit.NoErrf(t, err, "create queued delete: %v", err)

	var q operationqueue.Queue

	claimed, found, err := q.Claim(stateStore.OperationQueue(), operationqueue.ForegroundActivate, nil, nil)
	testkit.NoErrf(t, err, "claim after dependency failure: %v", err)
	testkit.Require(t, found, "expected queued delete to become claimable after blocked deploy is canceled")
	testkit.Requiref(t, claimed.ID == deleteOp.ID, "expected delete operation %s after dependency failure, got %s", deleteOp.ID, claimed.ID)

	op, err := stateStore.GetOperation(appDeploy.ID)
	testkit.NoErrf(t, err, "get blocked deploy: %v", err)
	testkit.Requiref(t, op.Status == model.OperationStatusCanceled, "expected blocked deploy status %q, got %q", model.OperationStatusCanceled, op.Status)
	testkit.Requiref(t, strings.Contains(op.ResultMessage, "superseded by app deletion"), "expected deletion supersession reason, got %q", op.ResultMessage)
}

func TestPendingDeleteCancelsStuckDeployBeforeClaim(t *testing.T) {
	for _, running := range []bool{false, true} {
		s := newQueueContractStore(t, strconv.FormatBool(running))
		tenant, err := s.CreateTenant("example")
		testkit.NoErr(t, err)
		project, err := s.CreateProject(tenant.ID, "example", "")
		testkit.NoErr(t, err)
		app, err := s.CreateApp(tenant.ID, project.ID, "example", "", model.AppSpec{RuntimeID: "runtime_managed_shared", Image: "example/image:latest", Replicas: 1, Ports: []int{8080}})
		testkit.NoErr(t, err)
		deploy, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
		testkit.NoErr(t, err)
		if running {
			if _, ok, err := s.TryClaimPendingOperation(deploy.ID); err != nil || !ok {
				t.Fatalf("claim %v %v", ok, err)
			}
		}
		deletion, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDelete})
		testkit.NoErr(t, err)
		var q operationqueue.Queue
		if claimed, found, err := q.Claim(s.OperationQueue(), operationqueue.ForegroundActivate, nil, nil); err != nil || !found || claimed.ID != deletion.ID {
			t.Fatalf("deletion claim: %s, found=%v, err=%v", claimed.ID, found, err)
		}
		op, err := s.GetOperation(deploy.ID)
		testkit.Requiref(t, !(err != nil || op.Status != model.OperationStatusCanceled), "deploy still active: %+v %v", op, err)
	}
}
