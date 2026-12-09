package store

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppImageTrackingQueuesAsBackgroundImport(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	tracking, err := s.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		AppID:    app.ID,
		ImageRef: "ghcr.io/acme/web:latest",
		Enabled:  true,
	})
	mustNoErr(t, err)

	op, err := s.ImageTracking().QueueAppImageTrackingImport(app, tracking, model.ActorTypeBootstrap, model.OperationRequestedByImageTracking)
	mustNoErr(t, err)
	testkit.Requiref(t, op.RequestedByID == model.OperationRequestedByImageTracking, "expected image tracking requested_by_id, got %q", op.RequestedByID)

	if _, found, err := s.ClaimNextPendingForegroundOperation(); err != nil {
		t.Fatalf("claim foreground operation: %v", err)
	} else if found {
		t.Fatal("image tracking import must not be claimed by foreground workers")
	}

	claimed, found, err := s.ClaimNextPendingGitHubSyncImportOperation()
	mustNoErr(t, err)
	testkit.Require(t, found, "expected background import operation")
	testkit.Requiref(t, !(claimed.ID != op.ID || claimed.TenantID != tenant.ID), "unexpected claimed operation: %+v", claimed)
}

func TestAppImageTrackingImportPreservesComposeMetadataFromUploadSource(t *testing.T) {
	t.Parallel()

	s, _, _, app := newAppImageTrackingTestStore(t)
	upload, err := s.CreateSourceUpload(app.TenantID, "demo.tgz", "application/gzip", []byte("archive"))
	mustNoErr(t, err)
	uploadSource := model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         upload.ID,
		UploadFilename:   upload.Filename,
		ArchiveSHA256:    upload.SHA256,
		ArchiveSizeBytes: upload.SizeBytes,
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		DockerfilePath:   "Dockerfile",
		BuildContextDir:  ".",
		ImageNameSuffix:  "web",
		ComposeService:   "web",
		ComposeDependsOn: []string{"api"},
		DetectedProvider: "dockerfile",
		DetectedStack:    "nextjs",
	}
	if _, err := s.UpdateAppOriginSource(app.ID, uploadSource); err != nil {
		t.Fatalf("update source: %v", err)
	}
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)

	tracking, err := s.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		AppID:    app.ID,
		ImageRef: "ghcr.io/acme/frontend:main",
		Enabled:  true,
	})
	mustNoErr(t, err)

	op, err := s.ImageTracking().QueueAppImageTrackingImport(app, tracking, model.ActorTypeBootstrap, model.OperationRequestedByImageTracking)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source")
	testkit.Requiref(t, op.DesiredSource.Type == model.AppSourceTypeDockerImage, "expected docker image source, got %q", op.DesiredSource.Type)
	testkit.Requiref(t, op.DesiredSource.ImageRef == tracking.ImageRef, "expected tracked image ref %q, got %q", tracking.ImageRef, op.DesiredSource.ImageRef)
	testkit.Requiref(t, op.DesiredSource.ImageNameSuffix == "web", "expected image suffix web, got %q", op.DesiredSource.ImageNameSuffix)
	testkit.Requiref(t, op.DesiredSource.ComposeService == "web", "expected compose service web, got %q", op.DesiredSource.ComposeService)
	testkit.Requiref(t, !(len(op.DesiredSource.ComposeDependsOn) != 1 || op.DesiredSource.ComposeDependsOn[0] != "api"), "expected compose dependency [api], got %v", op.DesiredSource.ComposeDependsOn)
	testkit.Requiref(t, op.DesiredSource.DetectedProvider == "dockerfile", "expected detected provider dockerfile, got %q", op.DesiredSource.DetectedProvider)
	testkit.Requiref(t, op.DesiredSource.DetectedStack == "nextjs", "expected detected stack nextjs, got %q", op.DesiredSource.DetectedStack)
}

func TestAppImageTrackingRecordsDeployDigest(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	assertImageTrackingRecordsDeployDigest(t, s, tenant, app)
}

func TestAppImageTrackingPostgresRecordsDeployDigest(t *testing.T) {
	s := platformStatePostgresFixture(t)
	tenant, _, app := seedAppImageTrackingTestStore(t, s, model.NewID("test-image-tracking"))
	assertImageTrackingRecordsDeployDigest(t, s, tenant, app)
}

func assertImageTrackingRecordsDeployDigest(t *testing.T, s *Store, tenant model.Tenant, app model.App) {
	t.Helper()
	tracking, err := s.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		AppID:    app.ID,
		ImageRef: "ghcr.io/acme/web:latest",
		Enabled:  true,
	})
	mustNoErr(t, err)

	spec := app.Spec
	spec.Image = "registry.fugue.local/acme/web@sha256:abc123"
	source := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         tracking.ImageRef,
		ResolvedImageRef: "registry.fugue.local/acme/web@sha256:abc123",
	}
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		RequestedByID: model.OperationRequestedByImageTracking,
		AppID:         app.ID,
		DesiredSpec:   &spec,
		DesiredSource: &source,
	})
	mustNoErr(t, err)
	if claimed, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found || claimed.ID != deployOp.ID {
		t.Fatalf("expected deploy operation %s, got %+v", deployOp.ID, claimed)
	}
	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/web.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	updated, err := s.ImageTracking().GetAppImageTracking(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, updated.LastDeployedDigest == "sha256:abc123", "expected deployed digest to be recorded, got %q", updated.LastDeployedDigest)
	testkit.Requiref(t, updated.LastOperationID == deployOp.ID, "expected last operation %s, got %s", deployOp.ID, updated.LastOperationID)
}

func TestAppImageTrackingClearsDeployDigestWhenDifferentSourceDeploys(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	tracking, err := s.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		AppID:    app.ID,
		ImageRef: "ghcr.io/acme/web:latest",
		Enabled:  true,
	})
	mustNoErr(t, err)

	trackedSpec := app.Spec
	trackedSpec.Image = "registry.fugue.local/acme/web@sha256:abc123"
	trackedSource := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         tracking.ImageRef,
		ResolvedImageRef: "registry.fugue.local/acme/web@sha256:abc123",
	}
	trackedDeployOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		RequestedByID: model.OperationRequestedByImageTracking,
		AppID:         app.ID,
		DesiredSpec:   &trackedSpec,
		DesiredSource: &trackedSource,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim tracked deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected tracked deploy operation")
	}
	if _, err := s.CompleteManagedOperation(trackedDeployOp.ID, "/tmp/web.yaml", "deployed"); err != nil {
		t.Fatalf("complete tracked deploy operation: %v", err)
	}

	uploadSpec := trackedSpec
	uploadSpec.Image = "registry.fugue.local/acme/web:upload-abc123"
	uploadSource := model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         "upload_123",
		UploadFilename:   "web.tgz",
		ArchiveSHA256:    "abc123",
		ArchiveSizeBytes: 128,
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		DockerfilePath:   "Dockerfile",
		BuildContextDir:  ".",
		ImageNameSuffix:  "web",
		ComposeService:   "web",
	}
	uploadDeployOp, err := s.CreateOperation(model.Operation{
		TenantID:      tenant.ID,
		Type:          model.OperationTypeDeploy,
		RequestedByID: "manual-upload",
		AppID:         app.ID,
		DesiredSpec:   &uploadSpec,
		DesiredSource: &uploadSource,
	})
	mustNoErr(t, err)
	if _, found, err := s.ClaimNextPendingOperation(); err != nil {
		t.Fatalf("claim upload deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected upload deploy operation")
	}
	if _, err := s.CompleteManagedOperation(uploadDeployOp.ID, "/tmp/web-upload.yaml", "deployed"); err != nil {
		t.Fatalf("complete upload deploy operation: %v", err)
	}

	updated, err := s.ImageTracking().GetAppImageTracking(tenant.ID, false, app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, updated.LastDeployedDigest == "", "expected deployed digest to be cleared after upload deploy, got %q", updated.LastDeployedDigest)
	testkit.Requiref(t, updated.LastOperationID == uploadDeployOp.ID, "expected last operation %s, got %s", uploadDeployOp.ID, updated.LastOperationID)
}

func TestAppImageTrackingCheckHistoryRecordsAndFilters(t *testing.T) {
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	tracking, err := s.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		TenantID: tenant.ID,
		AppID:    app.ID,
		ImageRef: "ghcr.io/acme/api:main",
		Enabled:  true,
	})
	mustNoErr(t, err)
	check, err := s.ImageTracking().CreateAppImageTrackingCheck(model.AppImageTrackingCheck{
		TenantID:         tenant.ID,
		AppID:            app.ID,
		TrackingID:       tracking.ID,
		ImageRef:         tracking.ImageRef,
		ObservedDigest:   "sha256:abc123",
		CurrentAppDigest: "sha256:def456",
		Decision:         model.AppImageTrackingDecisionQueued,
		OperationID:      "op_123",
		Event:            "poll",
	})
	mustNoErr(t, err)
	testkit.Require(t, check.ID != "", "expected generated check id")
	testkit.Requiref(t, !(check.TenantID != tenant.ID || check.AppID != app.ID || check.TrackingID != tracking.ID), "unexpected check scope: %+v", check)

	checks, err := s.ImageTracking().ListAppImageTrackingChecks(model.AppImageTrackingCheckFilter{
		TenantID: tenant.ID,
		AppID:    app.ID,
		Limit:    10,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(checks) != 1 || checks[0].ID != check.ID), "expected one recorded check, got %+v", checks)
	if checks[0].Decision != model.AppImageTrackingDecisionQueued {
		t.Fatalf("expected queued decision, got %q", checks[0].Decision)
	}
}

func TestAppImageTrackingCheckRetentionKeepsBoundedRecentHistory(t *testing.T) {
	const appImageTrackingCheckRetentionLimit = 200 // public history cap
	t.Parallel()

	s, tenant, _, app := newAppImageTrackingTestStore(t)
	tracking, err := s.ImageTracking().UpsertAppImageTracking(model.AppImageTracking{
		TenantID: tenant.ID,
		AppID:    app.ID,
		ImageRef: "ghcr.io/acme/api:main",
		Enabled:  true,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	for i := 0; i < appImageTrackingCheckRetentionLimit+5; i++ {
		if _, err := s.ImageTracking().CreateAppImageTrackingCheck(model.AppImageTrackingCheck{
			TenantID:   tenant.ID,
			AppID:      app.ID,
			TrackingID: tracking.ID,
			ImageRef:   tracking.ImageRef,
			Decision:   model.AppImageTrackingDecisionNoChange,
			SkipReason: "test",
			CheckedAt:  now.Add(-time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatalf("create check %d: %v", i, err)
		}
	}
	checks, err := s.ImageTracking().ListAppImageTrackingChecks(model.AppImageTrackingCheckFilter{
		TenantID: tenant.ID,
		AppID:    app.ID,
		Limit:    appImageTrackingCheckRetentionLimit + 10,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(checks) == appImageTrackingCheckRetentionLimit, "expected %d checks after retention, got %d", appImageTrackingCheckRetentionLimit, len(checks))
	if checks[0].CheckedAt.Before(checks[len(checks)-1].CheckedAt) {
		t.Fatalf("expected newest-first order, got first=%s last=%s", checks[0].CheckedAt, checks[len(checks)-1].CheckedAt)
	}
}

func newAppImageTrackingTestStore(t *testing.T) (*Store, model.Tenant, model.Project, model.App) {
	t.Helper()

	s := newStoreTestDatabase(t, "")
	tenant, project, app := seedAppImageTrackingTestStore(t, s, "Acme")
	return s, tenant, project, app
}

func seedAppImageTrackingTestStore(t *testing.T, s *Store, name string) (model.Tenant, model.Project, model.App) {
	t.Helper()
	tenant := mustCreateTenant(t, s, name)
	project := mustCreateProject(t, s, tenant.ID, "web", "web project")
	app, err := s.CreateApp(tenant.ID, project.ID, "web", "", model.AppSpec{
		Image:     "registry.fugue.local/acme/web@sha256:old",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:   500,
		MemoryMebibytes: 1024,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	return tenant, project, app
}
