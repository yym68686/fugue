package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestRecordImportedDistributedImageStrictVerifiesExactDestinationCacheGraph(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	mustNoErr(t, stateStore.Init())
	const (
		managedRef      = "registry.fugue.internal:5000/fugue-apps/demo:image-abc123"
		cacheEndpoint   = "http://203.0.113.20:5000"
		canonicalDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		configDigest    = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	verifyCalls := 0
	svc := &Service{
		Store:  stateStore,
		Logger: log.New(io.Discard, "", 0),
		Config: config.ControllerConfig{ImageStoreMode: "distributed"},
		verifyDestinationImageCache: func(_ context.Context, endpoint, imageRef string) (destinationImageCacheVerification, error) {
			verifyCalls++
			testkit.Requiref(t, !(endpoint != cacheEndpoint || imageRef != managedRef), "local graph verification target = %q %q, want %q %q", endpoint, imageRef, cacheEndpoint, managedRef)
			return destinationImageCacheVerification{
				Repo:                "fugue-apps/demo",
				Target:              "image-abc123",
				Available:           true,
				CanonicalDigest:     canonicalDigest,
				ReferencedBlobs:     []string{configDigest},
				ReferencedBlobBytes: 128,
			}, nil
		},
	}
	app := model.App{ID: "app_1", TenantID: "tenant_1"}
	op := model.Operation{ID: "op_1", AppID: app.ID, TenantID: app.TenantID}
	err := svc.recordImportedDistributedImage(context.Background(), app, op, managedRef, managedRef, importImageDestination{
		CacheEndpoint: cacheEndpoint,
		Target: deployImageTarget{
			RuntimeID:       "runtime_1",
			ClusterNodeName: "worker-1",
		},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, verifyCalls == 1, "expected one exact destination local-graph verification, got %d", verifyCalls)
	images, err := stateStore.ListImages(model.ImageFilter{AppID: app.ID, PlatformAdmin: true})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(images) != 1 || images[0].CanonicalDigest != canonicalDigest || images[0].LifecycleState != model.ImageLifecycleAvailable), "unexpected recorded image: %+v", images)
	replicas, err := stateStore.ListImageReplicas(model.ImageReplicaFilter{ImageID: images[0].ID, PlatformAdmin: true})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(replicas) != 1 || replicas[0].Digest != canonicalDigest || replicas[0].Status != model.ImageReplicaStatusPresent || replicas[0].CacheEndpoint != cacheEndpoint), "unexpected first replica: %+v", replicas)
}

func TestRecordImportedDistributedImageStrictRejectsIncompleteDestinationCacheGraph(t *testing.T) {
	t.Parallel()

	const (
		managedRef      = "registry.fugue.internal:5000/fugue-apps/demo:image-abc123"
		cacheEndpoint   = "http://203.0.113.20:5000"
		canonicalDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		otherDigest     = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	tests := []struct {
		name         string
		verification destinationImageCacheVerification
	}{
		{name: "unavailable", verification: destinationImageCacheVerification{Repo: "fugue-apps/demo", Target: "image-abc123"}},
		{name: "empty graph", verification: destinationImageCacheVerification{Repo: "fugue-apps/demo", Target: "image-abc123", Available: true, CanonicalDigest: canonicalDigest}},
		{name: "invalid graph digest", verification: destinationImageCacheVerification{Repo: "fugue-apps/demo", Target: "image-abc123", Available: true, CanonicalDigest: canonicalDigest, ReferencedBlobs: []string{"invalid"}, ReferencedBlobBytes: 128}},
		{name: "empty graph bytes", verification: destinationImageCacheVerification{Repo: "fugue-apps/demo", Target: "image-abc123", Available: true, CanonicalDigest: canonicalDigest, ReferencedBlobs: []string{otherDigest}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stateStore := newStoreTestDatabase(t, "")
			svc := &Service{
				Store:  stateStore,
				Logger: log.New(io.Discard, "", 0),
				Config: config.ControllerConfig{ImageStoreMode: "distributed"},
				verifyDestinationImageCache: func(_ context.Context, endpoint, imageRef string) (destinationImageCacheVerification, error) {
					testkit.Requiref(t, !(endpoint != cacheEndpoint || imageRef != managedRef), "unexpected local graph verification target %q %q", endpoint, imageRef)
					return tt.verification, nil
				},
			}
			app := model.App{ID: "app_1", TenantID: "tenant_1"}
			err := svc.recordImportedDistributedImage(
				context.Background(),
				app,
				model.Operation{ID: "op_1", AppID: app.ID, TenantID: app.TenantID},
				managedRef,
				managedRef,
				importImageDestination{CacheEndpoint: cacheEndpoint},
			)
			testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "destination image-cache")), "expected incomplete graph rejection, got %v", err)
			images, listErr := stateStore.ListImages(model.ImageFilter{PlatformAdmin: true})
			testkit.Requiref(t, listErr == nil, "list images: %v", listErr)
			testkit.Requiref(t, len(images) == 0, "failed verification must not publish an image record: %+v", images)
		})
	}
}

func TestHandleClaimedOperationFailsDeployWhenManagedImageIsMissingFromRegistry(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		CommitSHA:        "oldcommit",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-old",
	}, model.AppRoute{})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Image = "registry.pull.example/fugue-apps/demo:git-newcommit"
	desiredSource := *app.Source
	desiredSource.CommitSHA = "newcommit"
	desiredSource.ResolvedImageRef = "registry.push.example/fugue-apps/demo:git-newcommit"
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &desiredSpec,
		DesiredSource: &desiredSource,
	})
	mustNoErr(t, err)
	claimed, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected deploy operation to be claimable")

	svc := &Service{
		Store:            stateStore,
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			testkit.Requiref(t, imageRef == desiredSource.ResolvedImageRef, "unexpected managed image ref %q", imageRef)
			return false, nil, nil
		},
	}

	mustNoErr(t, svc.handleClaimedOperation(context.Background(), claimed))

	failedOp, err := stateStore.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, failedOp.Status == model.OperationStatusFailed, "expected failed deploy status, got %q", failedOp.Status)
	testkit.Requiref(t, strings.Contains(failedOp.ErrorMessage, "queued image rebuild"), "expected queued rebuild message, got %q", failedOp.ErrorMessage)
	ops, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	foundRebuild := false
	for _, candidate := range ops {
		if candidate.Type == model.OperationTypeImport && candidate.RequestedByID == model.OperationRequestedByImageRebuild {
			foundRebuild = true
			break
		}
	}
	testkit.Require(t, foundRebuild, "expected missing image to queue an import rebuild")
}

func TestMissingImageRebuildUsesFailureBackoff(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant, _ := stateStore.CreateTenant("rebuild backoff")
	project, _ := stateStore.CreateProject(tenant.ID, "apps", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image: "registry.fugue.internal:5000/fugue-apps/demo:old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared",
	}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", BuildStrategy: model.AppBuildStrategyDockerfile}, model.AppRoute{})
	mustNoErr(t, err)
	failedRebuild, err := stateStore.CreateOperation(model.Operation{
		TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeImport,
		RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByImageRebuild,
		DesiredSpec: &app.Spec, DesiredSource: model.AppBuildSource(app),
	})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil || !found {
		t.Fatalf("claim rebuild: found=%t err=%v", found, err)
	}
	if _, err := stateStore.FailOperation(failedRebuild.ID, "builder failed"); err != nil {
		t.Fatalf("fail rebuild: %v", err)
	}
	deploy, err := stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
	mustNoErr(t, err)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil || !found {
		t.Fatalf("claim deploy: found=%t err=%v", found, err)
	}
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), now: time.Now}
	if err := svc.handleMissingDeployImage(context.Background(), deploy, app, deployImageTarget{}, app.Spec.Image, "managed image"); !errors.Is(err, errOperationNoLongerActive) {
		t.Fatalf("expected deferred deploy completion, got %v", err)
	}
	ops, err := stateStore.ListOperationsByApp(app.TenantID, false, app.ID)
	mustNoErr(t, err)
	rebuilds := 0
	for _, op := range ops {
		if op.RequestedByID == model.OperationRequestedByImageRebuild {
			rebuilds++
		}
	}
	testkit.Requiref(t, rebuilds == 1, "failure backoff queued another rebuild: %+v", ops)
	failedDeploy, err := stateStore.GetOperation(deploy.ID)
	testkit.Requiref(t, !(err != nil || !strings.Contains(failedDeploy.ErrorMessage, "image rebuild deferred until")), "expected explicit rebuild backoff on deploy, op=%+v err=%v", failedDeploy, err)
}

func TestBackgroundReconcileQueuesSingleMissingImageRebuild(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "background rebuild")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image: "registry.fugue.internal:5000/fugue-apps/demo:old", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
	}, model.AppSource{
		Type: model.AppSourceTypeUpload, UploadID: "upload_rebuild", BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{})
	mustNoErr(t, err)
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0)}

	err = svc.handleMissingDeployImage(context.Background(), model.Operation{}, app, deployImageTarget{RuntimeID: app.Spec.RuntimeID}, app.Spec.Image, "managed image")
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "queued image rebuild operation")), "background reconcile must queue a rebuild, got %v", err)
	err = svc.handleMissingDeployImage(context.Background(), model.Operation{}, app, deployImageTarget{RuntimeID: app.Spec.RuntimeID}, app.Spec.Image, "managed image")
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "rebuild operation") || !strings.Contains(err.Error(), "already active")), "repeated background reconcile must reuse the active rebuild, got %v", err)

	ops, err := stateStore.ListOperationsByApp(app.TenantID, false, app.ID)
	mustNoErr(t, err)
	rebuilds := 0
	for _, candidate := range ops {
		if candidate.Type == model.OperationTypeImport && candidate.RequestedByID == model.OperationRequestedByImageRebuild {
			rebuilds++
		}
	}
	testkit.Requiref(t, rebuilds == 1, "expected exactly one background image rebuild, got %d: %+v", rebuilds, ops)
}

func TestMissingInternalImageDoesNotQueueUnrebuildableImport(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "internal image")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	ref := "registry.fugue.internal:5000/fugue-apps/runtime:missing"
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "runtime", "", model.AppSpec{Image: ref, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: ref, ResolvedImageRef: ref}, model.AppRoute{})
	mustNoErr(t, err)
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), registryPushBase: "registry.fugue.internal:5000", registryPullBase: "registry.fugue.internal:5000"}
	err = svc.handleMissingDeployImage(context.Background(), model.Operation{}, app, deployImageTarget{RuntimeID: app.Spec.RuntimeID}, ref, "managed image")
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "no rebuildable source")), "expected unrebuildable source rejection, got %v", err)
	ops, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	for _, op := range ops {
		testkit.Requiref(t, op.Type != model.OperationTypeImport, "unexpected rebuild operation: %+v", op)
	}
}

func TestHandleClaimedOperationFailsDeployWhenRuntimeImageIsMissingFromRegistry(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		CommitSHA:        "oldcommit",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-old",
	}, model.AppRoute{})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.Image = "ghcr.io/example/runtime:missing"
	desiredSource := *app.Source
	desiredSource.CommitSHA = "newcommit"
	desiredSource.ResolvedImageRef = "registry.push.example/fugue-apps/demo:git-newcommit"
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		AppID:         app.ID,
		DesiredSpec:   &desiredSpec,
		DesiredSource: &desiredSource,
	})
	mustNoErr(t, err)
	claimed, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected deploy operation to be claimable")

	svc := &Service{
		Store:            stateStore,
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			switch imageRef {
			case desiredSource.ResolvedImageRef:
				return true, nil, nil
			case desiredSpec.Image:
				return false, nil, nil
			default:
				t.Fatalf("unexpected image ref %q", imageRef)
				return false, nil, nil
			}
		},
	}

	mustNoErr(t, svc.handleClaimedOperation(context.Background(), claimed))

	failedOp, err := stateStore.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, failedOp.Status == model.OperationStatusFailed, "expected failed deploy status, got %q", failedOp.Status)
	testkit.Requiref(t, strings.Contains(failedOp.ErrorMessage, "runtime image"), "expected runtime image error, got %q", failedOp.ErrorMessage)
}

func TestHandleClaimedOperationFailsMigrateWhenManagedImageIsMissingFromRegistry(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	targetRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)

	app, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:git-old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		CommitSHA:        "oldcommit",
		ResolvedImageRef: "registry.push.example/fugue-apps/demo:git-old",
	}, model.AppRoute{})
	mustNoErr(t, err)

	desiredSpec := app.Spec
	desiredSpec.RuntimeID = targetRuntime.ID
	desiredSource := *app.Source
	op, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeMigrate,
		AppID:           app.ID,
		TargetRuntimeID: targetRuntime.ID,
		DesiredSpec:     &desiredSpec,
		DesiredSource:   &desiredSource,
	})
	mustNoErr(t, err)
	claimed, found, err := stateStore.ClaimNextPendingOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected migrate operation to be claimable")

	svc := &Service{
		Store:            stateStore,
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			testkit.Requiref(t, imageRef == desiredSource.ResolvedImageRef, "unexpected managed image ref %q", imageRef)
			return false, nil, nil
		},
	}

	mustNoErr(t, svc.handleClaimedOperation(context.Background(), claimed))

	failedOp, err := stateStore.GetOperation(op.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, failedOp.Status == model.OperationStatusFailed, "expected failed migrate status, got %q", failedOp.Status)
	testkit.Requiref(t, strings.Contains(failedOp.ErrorMessage, "queued image rebuild"), "expected queued rebuild message, got %q", failedOp.ErrorMessage)
	ops, err := stateStore.ListOperationsByApp(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	foundRebuild := false
	for _, candidate := range ops {
		if candidate.Type == model.OperationTypeImport && candidate.RequestedByID == model.OperationRequestedByImageRebuild {
			foundRebuild = true
			break
		}
	}
	testkit.Require(t, foundRebuild, "expected missing image to queue an import rebuild")
	gotApp, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotApp.Spec.RuntimeID == app.Spec.RuntimeID, "expected app runtime to remain %q, got %q", app.Spec.RuntimeID, gotApp.Spec.RuntimeID)
}

func TestEnsureManagedDeployImageReadyInspectsPullBaseRuntimeViaPushBase(t *testing.T) {
	t.Parallel()

	managedRef := "registry.push.example/fugue-apps/demo:git-newcommit"
	runtimePullRef := "registry.pull.example/fugue-apps/runtime@sha256:abc123"
	runtimePushRef := "registry.push.example/fugue-apps/runtime@sha256:abc123"
	app := model.App{
		Spec: model.AppSpec{
			Image:    runtimePullRef,
			Replicas: 1,
		},
		Source: &model.AppSource{
			ResolvedImageRef: managedRef,
		},
	}

	inspected := make([]string, 0, 2)
	svc := &Service{
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			inspected = append(inspected, imageRef)
			switch imageRef {
			case managedRef, runtimePushRef:
				return true, nil, nil
			case runtimePullRef:
				t.Fatalf("controller should not inspect node-only registry pull ref %q", imageRef)
			default:
				t.Fatalf("unexpected image ref %q", imageRef)
			}
			return false, nil, nil
		},
	}

	mustNoErr(t, svc.ensureManagedDeployImageReady(context.Background(), app, runtimepkg.SchedulingConstraints{}))
	testkit.Requiref(t, !(len(inspected) != 2 || inspected[0] != managedRef || inspected[1] != runtimePushRef), "expected inspect refs [%q %q], got %v", managedRef, runtimePushRef, inspected)
}

func TestEnsureManagedDeployImageReadyDoesNotInspectPullBaseAliasAfterPushRefMiss(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	mustNoErr(t, stateStore.Init())

	managedRef := "registry.push.example/fugue-apps/demo:git-newcommit"
	runtimePullRef := "registry.pull.example/fugue-apps/runtime@sha256:abc123"
	runtimePushRef := "registry.push.example/fugue-apps/runtime@sha256:abc123"
	app := model.App{
		ID:       "app_1",
		TenantID: "tenant_1",
		Spec: model.AppSpec{
			Image:     runtimePullRef,
			Replicas:  1,
			RuntimeID: "runtime_1",
		},
		Source: &model.AppSource{
			ResolvedImageRef: managedRef,
		},
	}
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:  app.TenantID,
		AppID:     app.ID,
		ImageRef:  runtimePullRef,
		RuntimeID: app.Spec.RuntimeID,
		Status:    model.ImageLocationStatusPresent,
	}); err != nil {
		t.Fatalf("record image location: %v", err)
	}

	inspected := make([]string, 0, 2)
	svc := &Service{
		Store:                         stateStore,
		registryPushBase:              "registry.push.example",
		registryPullBase:              "registry.pull.example",
		importImageInspectMaxAttempts: 1,
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			inspected = append(inspected, imageRef)
			switch imageRef {
			case managedRef:
				return true, nil, nil
			case runtimePushRef:
				return false, nil, nil
			case runtimePullRef:
				t.Fatalf("controller should not inspect node-only registry pull ref %q", imageRef)
			default:
				t.Fatalf("unexpected image ref %q", imageRef)
			}
			return false, nil, nil
		},
	}

	mustNoErr(t, svc.ensureManagedDeployImageReady(context.Background(), app, runtimepkg.SchedulingConstraints{}))
	testkit.Requiref(t, !(len(inspected) != 2 || inspected[0] != managedRef || inspected[1] != runtimePushRef), "expected inspect refs [%q %q], got %v", managedRef, runtimePushRef, inspected)
}

func TestEnsureManagedDeployImageReadyAllowsRuntimeDigestWhenManagedSourceTagIsStale(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	mustNoErr(t, stateStore.Init())

	managedRef := "registry.push.example/fugue-apps/demo:git-old"
	runtimePullRef := "registry.pull.example/fugue-apps/demo@sha256:abc123"
	runtimePushRef := "registry.push.example/fugue-apps/demo@sha256:abc123"
	app := model.App{
		ID:       "app_1",
		TenantID: "tenant_1",
		Spec: model.AppSpec{
			Image:     runtimePullRef,
			Replicas:  1,
			RuntimeID: "runtime_1",
		},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeGitHubPublic,
			RepoURL:          "https://github.com/example/demo",
			CommitSHA:        "old",
			ResolvedImageRef: managedRef,
		},
	}
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:  app.TenantID,
		AppID:     app.ID,
		ImageRef:  runtimePullRef,
		RuntimeID: app.Spec.RuntimeID,
		Status:    model.ImageLocationStatusPresent,
	}); err != nil {
		t.Fatalf("record runtime digest location: %v", err)
	}

	inspected := make([]string, 0, 2)
	svc := &Service{
		Store:                         stateStore,
		registryPushBase:              "registry.push.example",
		registryPullBase:              "registry.pull.example",
		importImageInspectMaxAttempts: 1,
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			inspected = append(inspected, imageRef)
			switch imageRef {
			case managedRef, runtimePushRef:
				return false, nil, nil
			case runtimePullRef:
				t.Fatalf("controller should not inspect node-only registry pull ref %q", imageRef)
			default:
				t.Fatalf("unexpected image ref %q", imageRef)
			}
			return false, nil, nil
		},
	}

	mustNoErr(t, svc.ensureManagedDeployImageReady(context.Background(), app, runtimepkg.SchedulingConstraints{}))
	testkit.Requiref(t, !(len(inspected) != 2 || inspected[0] != managedRef || inspected[1] != runtimePushRef), "expected inspect refs [%q %q], got %v", managedRef, runtimePushRef, inspected)
}

func TestManagedReconcileImageGuardTrustsMatchingServingDeployment(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.fugue.internal:5000/fugue-apps/demo:git-current",
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
		Source: &model.AppSource{ResolvedImageRef: "registry.fugue.internal:5000/fugue-apps/demo:git-current"},
	}
	scheduling := runtimepkg.SchedulingConstraints{}
	svc := &Service{
		Config: config.ControllerConfig{ImageStoreMode: "distributed"},
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("a matching serving deployment must bypass inventory inspection")
			return false, nil, nil
		},
	}
	deployment := readyKubeDeployment(runtimepkg.RuntimeAppResourceName(app), app.Spec.Replicas)
	setKubeDeploymentPrimaryImage(&deployment, app.Name, app.Spec.Image)
	deployment.Metadata.Annotations = map[string]string{
		runtimepkg.FugueAnnotationReleaseKey: svc.expectedManagedAppReleaseKey(app, scheduling),
	}
	payload, err := json.Marshal(deployment)
	mustNoErr(t, err)
	client := &kubeClient{
		baseURL: "https://kubernetes.example",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			testkit.Requiref(t, !(req.Method != http.MethodGet || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/app-demo"), "unexpected request %s %s", req.Method, req.URL.Path)
			return okJSONResponse(string(payload)), nil
		})},
	}

	mustNoErr(t, svc.ensureManagedReconcileDeployImageReady(context.Background(), client, "tenant-demo", app, scheduling))
}

func TestManagedReconcileImageGuardChecksChangedRelease(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.fugue.internal:5000/fugue-apps/demo:git-next",
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
		Source: &model.AppSource{ResolvedImageRef: "registry.fugue.internal:5000/fugue-apps/demo:git-next"},
	}
	svc := &Service{Config: config.ControllerConfig{ImageStoreMode: "distributed"}}
	deployment := readyKubeDeployment(runtimepkg.RuntimeAppResourceName(app), app.Spec.Replicas)
	setKubeDeploymentPrimaryImage(&deployment, app.Name, "registry.fugue.internal:5000/fugue-apps/demo:git-current")
	deployment.Metadata.Annotations = map[string]string{runtimepkg.FugueAnnotationReleaseKey: "release-current"}
	payload, err := json.Marshal(deployment)
	mustNoErr(t, err)
	client := &kubeClient{
		baseURL: "https://kubernetes.example",
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return okJSONResponse(string(payload)), nil
		})},
	}

	err = svc.ensureManagedReconcileDeployImageReady(context.Background(), client, "tenant-demo", app, runtimepkg.SchedulingConstraints{})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "missing")), "changed release must still require image evidence, got %v", err)
}

func TestDeployImageRefAvailableUsesLocationEvidenceWhenNodeLocalBuilderRegistryEnabled(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	mustNoErr(t, stateStore.Init())

	app := model.App{
		ID:       "app_1",
		TenantID: "tenant_1",
		Spec: model.AppSpec{
			Image:    "registry.pull.example/fugue-apps/demo:git-abc123",
			Replicas: 1,
		},
	}
	managedRef := "registry.push.example/fugue-apps/demo:git-abc123"
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID: app.TenantID,
		AppID:    app.ID,
		ImageRef: managedRef,
		Status:   model.ImageLocationStatusPresent,
	}); err != nil {
		t.Fatalf("record image location: %v", err)
	}

	svc := &Service{
		Store:                         stateStore,
		registryPushBase:              "registry.push.example",
		registryPullBase:              "registry.pull.example",
		builderRegistryPushBase:       "127.0.0.1:5000",
		importImageInspectMaxAttempts: 1,
		inspectManagedImage: func(_ context.Context, imageRef string) (bool, map[string]int64, error) {
			testkit.Requiref(t, imageRef == managedRef, "unexpected image ref %q", imageRef)
			return false, nil, errors.New("central registry unavailable")
		},
	}

	exists, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{}, managedRef)
	mustNoErr(t, err)
	testkit.Require(t, exists, "expected location evidence to make deploy image available")
}

func TestStrictDistributedDeploySchedulesTargetReplicaInsteadOfRegistryFallback(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Distributed Deploy Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-source", "https://worker-source.example.com", nil, "worker-source", "machine-source", "v2", "join-v2", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage}); err != nil {
		t.Fatalf("enroll source updater: %v", err)
	}
	targetUpdater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-target", "https://worker-target.example.com", nil, "worker-target", "machine-target", "v2", "join-v2", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage})
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		NodeID:          "machine-source",
		ClusterNodeName: "worker-source",
		CacheEndpoint:   "http://worker-source.example.com:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert source replica: %v", err)
	}
	app := model.App{
		ID:       image.AppID,
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     image.ImageRef,
			Replicas:  1,
			RuntimeID: targetUpdater.RuntimeID,
		},
		Source: &model.AppSource{ResolvedImageRef: image.ImageRef},
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry")
			return false, nil, nil
		},
	}

	available, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{
		RuntimeID:       targetUpdater.RuntimeID,
		ClusterNodeName: targetUpdater.ClusterNodeName,
	}, image.ImageRef)
	testkit.Requiref(t, errors.Is(err, errDeployImageReplicationPending), "expected pending deploy image replication, got available=%v err=%v", available, err)
	tasks, err := stateStore.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true, Status: model.ImageReplicationTaskStatusPending})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Priority != model.ImageReplicationPriorityDeployBlocking || tasks[0].TargetClusterNodeName != targetUpdater.ClusterNodeName), "expected deploy-blocking target replication task, got %+v", tasks)
	nodeTasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, targetUpdater.ID, model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(nodeTasks) != 1 || nodeTasks[0].Type != model.NodeUpdateTaskTypeReplicateAppImage), "expected replicate-app-image node task, got %+v", nodeTasks)
}

func TestStrictDistributedDeployUsesTargetLocationWhenReplicaLeaseExpired(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Distributed Location Deploy Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-source", "https://worker-source.example.com", nil, "worker-source", "machine-source", "v2", "join-v2", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage}); err != nil {
		t.Fatalf("enroll source updater: %v", err)
	}
	targetUpdater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-target", "https://worker-target.example.com", nil, "worker-target", "machine-target", "v6", "join-v1", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages})
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	expired := now.Add(-time.Hour)
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		NodeID:          "machine-source",
		ClusterNodeName: "worker-source",
		CacheEndpoint:   "http://worker-source.example.com:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert source replica: %v", err)
	}
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		NodeID:          targetUpdater.MachineID,
		RuntimeID:       targetUpdater.RuntimeID,
		ClusterNodeName: targetUpdater.ClusterNodeName,
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &expired,
		LeaseExpiresAt:  &expired,
	}); err != nil {
		t.Fatalf("upsert expired target replica: %v", err)
	}
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		ImageRef:        image.ImageRef,
		Digest:          image.CanonicalDigest,
		NodeID:          targetUpdater.MachineID,
		RuntimeID:       targetUpdater.RuntimeID,
		ClusterNodeName: targetUpdater.ClusterNodeName,
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &now,
	}); err != nil {
		t.Fatalf("upsert target image location: %v", err)
	}
	app := model.App{
		ID:       image.AppID,
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     image.ImageRef,
			Replicas:  1,
			RuntimeID: targetUpdater.RuntimeID,
		},
		Source: &model.AppSource{ResolvedImageRef: image.ImageRef},
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry")
			return false, nil, nil
		},
	}

	available, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{
		RuntimeID:       targetUpdater.RuntimeID,
		ClusterNodeName: targetUpdater.ClusterNodeName,
	}, image.ImageRef)
	mustNoErr(t, err)
	testkit.Require(t, available, "expected target image location evidence to make deploy image available")
	tasks, err := stateStore.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true, Status: model.ImageReplicationTaskStatusPending})
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "expected no target replication task when location is present, got %+v", tasks)
	nodeTasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, targetUpdater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(nodeTasks) == 0, "expected no node update task when location is present, got %+v", nodeTasks)
}

func TestStrictDistributedDeployReportsStaleInventoryInsteadOfRebuildWhenLocationExists(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Distributed Stale Inventory Tenant")
	imageRef := "registry.fugue.internal:5000/fugue-apps/demo:git-abc"
	app := model.App{
		ID:       "app_1",
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     imageRef,
			Replicas:  1,
			RuntimeID: "runtime_abstract_shared",
		},
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         imageRef,
			ResolvedImageRef: imageRef,
		},
	}
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleLost,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           app.ID,
		NodeID:          "machine-target",
		RuntimeID:       "runtime_physical",
		ClusterNodeName: "worker-target",
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageReplicaStatusStale,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert stale target replica: %v", err)
	}
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		Digest:          image.CanonicalDigest,
		NodeID:          "machine-target",
		RuntimeID:       "runtime_physical",
		ClusterNodeName: "worker-target",
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &now,
	}); err != nil {
		t.Fatalf("upsert target image location: %v", err)
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry when image index exists")
			return false, nil, nil
		},
	}

	err = svc.ensureManagedDeployImageReady(context.Background(), app, runtimepkg.SchedulingConstraints{})
	testkit.Require(t, err != nil, "expected stale inventory error")
	if !strings.Contains(err.Error(), "image-cache inventory is stale/incomplete") {
		t.Fatalf("expected stale inventory evidence, got %q", err.Error())
	}
	if strings.Contains(err.Error(), "needs rebuild") {
		t.Fatalf("expected stale inventory error not rebuild guidance, got %q", err.Error())
	}
	refreshedImage, err := stateStore.GetImage(image.ID, tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, refreshedImage.LifecycleState == model.ImageLifecycleAvailable, "expected location evidence to restore lost image, got %q", refreshedImage.LifecycleState)
}

func TestImageReplicaPolicyRestoresLostImageWhenLocationEvidenceExists(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Replica Policy Location Tenant")
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleLost,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		NodeID:          "machine-target",
		RuntimeID:       "runtime_physical",
		ClusterNodeName: "worker-target",
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageReplicaStatusStale,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert stale replica: %v", err)
	}
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		ImageRef:        image.ImageRef,
		Digest:          image.CanonicalDigest,
		NodeID:          "machine-target",
		RuntimeID:       "runtime_physical",
		ClusterNodeName: "worker-target",
		CacheEndpoint:   "http://worker-target.example.com:5000",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &now,
	}); err != nil {
		t.Fatalf("upsert image location: %v", err)
	}
	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
	}

	mustNoErr(t, svc.ensureImageReplicaPolicy(context.Background(), image))
	refreshedImage, err := stateStore.GetImage(image.ID, tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, refreshedImage.LifecycleState == model.ImageLifecycleAvailable, "expected location evidence to restore lost image, got %q", refreshedImage.LifecycleState)
}

func TestStrictDistributedDeployPinnedManagedSharedTargetUsesClusterNode(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Pinned Shared Deploy Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-source", "https://worker-source.example.com", nil, "worker-source", "machine-source", "v2", "join-v2", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage}); err != nil {
		t.Fatalf("enroll source updater: %v", err)
	}
	targetUpdater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-target", "https://worker-target.example.com", nil, "worker-target", "machine-target", "v2", "join-v2", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage})
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		NodeID:          "machine-source",
		ClusterNodeName: "worker-source",
		CacheEndpoint:   "http://worker-source.example.com:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert source replica: %v", err)
	}
	app := model.App{
		ID:       image.AppID,
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     image.ImageRef,
			Replicas:  1,
			RuntimeID: "runtime_managed_shared",
		},
		Source: &model.AppSource{ResolvedImageRef: image.ImageRef},
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry")
			return false, nil, nil
		},
	}

	target := svc.deployImageTarget(app, runtimepkg.SchedulingConstraints{
		NodeSelector: map[string]string{kubeHostnameLabelKey: targetUpdater.ClusterNodeName},
	})
	testkit.Requiref(t, !(target.RuntimeID != "" || target.ClusterNodeName != targetUpdater.ClusterNodeName), "expected pinned deploy target to use only cluster node, got %+v", target)
	available, err := svc.deployImageRefAvailable(context.Background(), app, target, image.ImageRef)
	testkit.Requiref(t, errors.Is(err, errDeployImageReplicationPending), "expected pending deploy image replication, got available=%v err=%v", available, err)
	tasks, err := stateStore.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true, Status: model.ImageReplicationTaskStatusPending})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Priority != model.ImageReplicationPriorityDeployBlocking || tasks[0].TargetClusterNodeName != targetUpdater.ClusterNodeName), "expected deploy-blocking target replication task, got %+v", tasks)
}

func TestStrictDistributedDeployAllowsAbstractManagedSharedTargetWithHealthyReplica(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Abstract Shared Deploy Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	sourceUpdater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-source", "https://worker-source.example.com", nil, "worker-source", "machine-source", "v2", "join-v2", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage})
	mustNoErr(t, err)
	sharedRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "managed-shared-abstract", model.RuntimeTypeManagedShared, "", nil)
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           image.AppID,
		NodeID:          sourceUpdater.MachineID,
		RuntimeID:       sourceUpdater.RuntimeID,
		ClusterNodeName: sourceUpdater.ClusterNodeName,
		CacheEndpoint:   "http://worker-source.example.com:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	}); err != nil {
		t.Fatalf("upsert source replica: %v", err)
	}
	app := model.App{
		ID:       image.AppID,
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     image.ImageRef,
			Replicas:  1,
			RuntimeID: sharedRuntime.ID,
		},
		Source: &model.AppSource{ResolvedImageRef: image.ImageRef},
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed", ImageStoreMinReplicas: 2, ImageStoreTargetReplicas: 2},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry")
			return false, nil, nil
		},
	}

	available, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{
		RuntimeID: sharedRuntime.ID,
	}, image.ImageRef)
	mustNoErr(t, err)
	testkit.Require(t, available, "expected healthy replica to allow abstract managed-shared deploy target")
	tasks, err := stateStore.ListImageReplicationTasks(model.ImageReplicationTaskFilter{ImageID: image.ID, PlatformAdmin: true, Status: model.ImageReplicationTaskStatusPending})
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "expected no deploy-blocking replication task for abstract target, got %+v", tasks)
}

func TestStrictDistributedDeployWithoutImageIndexDoesNotInspectRegistry(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Registryless Missing Tenant")
	imageRef := "registry.fugue.internal:5000/fugue-apps/missing:git-abc"
	app := model.App{
		ID:       "app_1",
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:    imageRef,
			Replicas: 1,
		},
		Source: &model.AppSource{ResolvedImageRef: imageRef},
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed"},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry when image index is missing")
			return false, nil, nil
		},
	}

	available, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{}, imageRef)
	mustNoErr(t, err)
	testkit.Require(t, !available, "expected missing registryless image without index or location evidence to be unavailable")
}

func TestStrictDistributedDeployUsesLegacyLocationEvidenceWithoutRegistryFallback(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Registryless Location Tenant")
	imageRef := "registry.fugue.internal:5000/fugue-apps/legacy:git-abc"
	app := model.App{
		ID:       "app_1",
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     imageRef,
			Replicas:  1,
			RuntimeID: "runtime_1",
		},
		Source: &model.AppSource{ResolvedImageRef: imageRef},
	}
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		RuntimeID:       "runtime_1",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1.example.com:5000",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &now,
	}); err != nil {
		t.Fatalf("upsert legacy image location: %v", err)
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed"},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		inspectManagedImage: func(context.Context, string) (bool, map[string]int64, error) {
			t.Fatal("strict distributed deploy must not inspect the central registry when node-local location evidence exists")
			return false, nil, nil
		},
	}

	available, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{
		RuntimeID:       "runtime_1",
		ClusterNodeName: "worker-1",
	}, imageRef)
	mustNoErr(t, err)
	testkit.Require(t, available, "expected node-local location evidence to make strict distributed deploy available")
}

func TestStrictDistributedDeployIgnoresExpiredLegacyLocationEvidence(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Expired Registryless Location Tenant")
	imageRef := "registry.fugue.internal:5000/fugue-apps/legacy:git-abc"
	app := model.App{
		ID:       "app_1",
		TenantID: tenant.ID,
		Spec: model.AppSpec{
			Image:     imageRef,
			Replicas:  1,
			RuntimeID: "runtime_1",
		},
		Source: &model.AppSource{ResolvedImageRef: imageRef},
	}
	reportedAt := time.Now().UTC()
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		RuntimeID:       "runtime_1",
		ClusterNodeName: "worker-1",
		CacheEndpoint:   "http://worker-1.example.com:5000",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &reportedAt,
	}); err != nil {
		t.Fatalf("upsert legacy image location: %v", err)
	}
	svc := &Service{
		Store:            stateStore,
		Config:           config.ControllerConfig{ImageStoreMode: "distributed", ImageCacheInventoryTTL: 2 * time.Hour},
		registryPushBase: "registry.fugue.internal:5000",
		registryPullBase: "registry.fugue.internal:5000",
		now:              func() time.Time { return reportedAt.Add(3 * time.Hour) },
	}

	available, err := svc.deployImageRefAvailable(context.Background(), app, deployImageTarget{
		RuntimeID:       "runtime_1",
		ClusterNodeName: "worker-1",
	}, imageRef)
	mustNoErr(t, err)
	testkit.Require(t, !available, "expired image-location evidence must not make a missing image deployable")
}

func TestScheduleImageHydrationSkipsLegacyUpdaterWithoutWarning(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Image Hydration Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v1",
		"join-v1",
		nil,
	)
	mustNoErr(t, err)

	var logs bytes.Buffer
	svc := &Service{
		Store:  stateStore,
		Logger: log.New(&logs, "", 0),
	}
	app := model.App{ID: "app_1", TenantID: tenant.ID}
	target := deployImageTarget{RuntimeID: updater.RuntimeID, ClusterNodeName: updater.ClusterNodeName}

	svc.scheduleImageHydration(context.Background(), app, target, "registry.example/app@sha256:abc")

	tasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "expected no hydrate task for legacy updater, got %+v", tasks)
	if logs.Len() != 0 {
		t.Fatalf("expected no warning log for unsupported optional hydrate task, got %q", logs.String())
	}
}

func TestScheduleImageHydrationCreatesTaskForCapableUpdater(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Image Hydration Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	)
	mustNoErr(t, err)

	svc := &Service{
		Store:  stateStore,
		Logger: log.New(io.Discard, "", 0),
	}
	app := model.App{ID: "app_1", TenantID: tenant.ID}
	imageRef := "registry.example/app@sha256:abc"

	svc.scheduleImageHydration(context.Background(), app, deployImageTarget{RuntimeID: updater.RuntimeID, ClusterNodeName: updater.ClusterNodeName}, imageRef)

	tasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 1, "expected one hydrate task, got %+v", tasks)
	if tasks[0].Type != model.NodeUpdateTaskTypePrepullAppImages || tasks[0].Payload["images"] != imageRef {
		t.Fatalf("unexpected hydrate task: %+v", tasks[0])
	}
}

func TestScheduleImageHydrationSkipsFilesystemPressureTarget(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Image Hydration Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-pressure",
		"https://worker-pressure.example.com",
		nil,
		"worker-pressure",
		"machine-pressure",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	)
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:                updater.MachineID,
		RuntimeID:             updater.RuntimeID,
		ClusterNodeName:       updater.ClusterNodeName,
		FilesystemUsedPercent: 90,
		ObservedAt:            time.Now().UTC(),
		Status:                "pressure",
	}, nil); err != nil {
		t.Fatalf("upsert pressure inventory: %v", err)
	}

	var logs bytes.Buffer
	svc := &Service{
		Store:  stateStore,
		Logger: log.New(&logs, "", 0),
	}
	app := model.App{ID: "app_1", TenantID: tenant.ID}

	svc.scheduleImageHydration(context.Background(), app, deployImageTarget{RuntimeID: updater.RuntimeID, ClusterNodeName: updater.ClusterNodeName}, "registry.example/app@sha256:abc")

	tasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "expected pressure target to skip hydrate task, got %+v", tasks)
	if !strings.Contains(logs.String(), "filesystem_pressure") {
		t.Fatalf("expected filesystem_pressure skip log, got %q", logs.String())
	}
}

func TestScheduleImageHydrationSkipsRecentlyMissingImageLocation(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)
	tenant := mustCreateTenant(t, stateStore, "Image Hydration Tenant")
	reportTenant := mustCreateTenant(t, stateStore, "Image Reporter Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	)
	mustNoErr(t, err)

	svc := &Service{
		Store:  stateStore,
		Logger: log.New(io.Discard, "", 0),
	}
	app := model.App{ID: "app_1", TenantID: tenant.ID}
	imageRef := "registry.example/app@sha256:abc"
	seenAt := time.Now().UTC().Add(-imageHydrationMissingRetryAfter - time.Minute)
	if _, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        reportTenant.ID,
		AppID:           "app_reporter",
		ImageRef:        imageRef,
		RuntimeID:       updater.RuntimeID,
		ClusterNodeName: updater.ClusterNodeName,
		Status:          model.ImageLocationStatusMissing,
		LastSeenAt:      &seenAt,
	}); err != nil {
		t.Fatalf("upsert missing image location: %v", err)
	}

	svc.scheduleImageHydration(context.Background(), app, deployImageTarget{RuntimeID: updater.RuntimeID, ClusterNodeName: updater.ClusterNodeName}, imageRef)

	tasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "expected recent missing location to suppress hydrate task, got %+v", tasks)
}

func TestScheduleImageHydrationRetriesOldMissingImageLocation(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)
	tenant := mustCreateTenant(t, stateStore, "Image Hydration Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	)
	mustNoErr(t, err)

	svc := &Service{
		Store:  stateStore,
		Logger: log.New(io.Discard, "", 0),
	}
	app := model.App{ID: "app_1", TenantID: tenant.ID}
	imageRef := "registry.example/app@sha256:abc"
	seenAt := time.Now().UTC().Add(-imageHydrationMissingRetryAfter - time.Minute)
	location, err := stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		RuntimeID:       updater.RuntimeID,
		ClusterNodeName: updater.ClusterNodeName,
		Status:          model.ImageLocationStatusMissing,
		LastSeenAt:      &seenAt,
	})
	mustNoErr(t, err)
	result, err := openStoreTestSQL(t, storePath).Exec(`UPDATE fugue_image_locations SET updated_at = $2 WHERE id = $1`, location.ID, seenAt)
	mustNoErr(t, err)
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("age image location: updated %d records: %v", n, err)
	}

	svc.scheduleImageHydration(context.Background(), app, deployImageTarget{RuntimeID: updater.RuntimeID, ClusterNodeName: updater.ClusterNodeName}, imageRef)

	tasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 1, "expected old missing location to allow hydrate retry, got %+v", tasks)
	if tasks[0].Type != model.NodeUpdateTaskTypePrepullAppImages || tasks[0].Payload["images"] != imageRef {
		t.Fatalf("unexpected hydrate retry task: %+v", tasks[0])
	}
}

func TestScheduleImageHydrationNormalizesLegacyManagedRegistryRef(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Image Hydration Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	updater, _, err := stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"worker-1",
		"machine-1",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePrepullAppImages},
	)
	mustNoErr(t, err)

	svc := &Service{
		Store:            stateStore,
		Logger:           log.New(io.Discard, "", 0),
		registryPushBase: "fugue-fugue-registry.fugue-system.svc.cluster.local:5000",
		registryPullBase: "registry.fugue.internal:5000",
	}
	app := model.App{ID: "app_1", TenantID: tenant.ID}
	legacyRef := "fugue-fugue-registry.fugue-system.svc.cluster.local:5000/fugue-apps/demo:git-abc"
	wantRef := "registry.fugue.internal:5000/fugue-apps/demo:git-abc"

	svc.scheduleImageHydration(context.Background(), app, deployImageTarget{RuntimeID: updater.RuntimeID, ClusterNodeName: updater.ClusterNodeName}, legacyRef)

	tasks, err := stateStore.ListNodeUpdateTasks(tenant.ID, false, updater.ID, "")
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 1, "expected one hydrate task, got %+v", tasks)
	if tasks[0].Payload["images"] != wantRef || tasks[0].Payload["image_ref"] != wantRef {
		t.Fatalf("expected normalized hydrate image %q, got %+v", wantRef, tasks[0].Payload)
	}
}

func TestDeployImageRebuildSourceDistinguishesOriginAndCachedOutput(t *testing.T) {
	svc := &Service{registryPushBase: "cache.example:5000", registryPullBase: "registry.example:5000"}
	cached := &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "cache.example:5000/apps/demo:missing"}
	for _, tc := range []struct {
		name          string
		build, origin *model.AppSource
		want          string
	}{
		{name: "internal only", build: cached},
		{name: "external with internal output", build: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:latest", ResolvedImageRef: cached.ImageRef}, want: model.AppSourceTypeDockerImage},
		{name: "origin archive", build: cached, origin: &model.AppSource{Type: model.AppSourceTypeUpload, UploadID: "upload-demo"}, want: model.AppSourceTypeUpload},
		{name: "origin repo", build: cached, origin: &model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo"}, want: model.AppSourceTypeGitHubPublic},
		{name: "resolved output only", build: &model.AppSource{Type: model.AppSourceTypeDockerImage, ResolvedImageRef: cached.ImageRef}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := svc.deployImageRebuildSource(model.App{BuildSource: tc.build, OriginSource: tc.origin})
			if tc.want == "" {
				testkit.Requiref(t, got == nil, "unexpected rebuild source: %+v", got)
			} else if got == nil || got.Type != tc.want {
				t.Fatalf("source=%+v want type=%s", got, tc.want)
			}
		})
	}
}
