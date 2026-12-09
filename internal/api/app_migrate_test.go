package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestMigrateAppDryRunChecksRuntimeVisibility(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	owner := mustCreateTenant(t, s, "Runtime Owner")
	consumer := mustCreateTenant(t, s, "Runtime Consumer")
	project := mustCreateProject(t, s, consumer.ID, "demo", "")
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(owner.ID, "owner-private-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, consumer.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	app := testkit.Must(s.CreateApp(consumer.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID, "dry_run": true})
	mustStatus(t, recorder, http.StatusOK)
	var response struct {
		Impact model.AppMoveImpact `json:"impact"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, !response.Impact.Pass, "expected dry-run impact to fail for hidden runtime, got %+v", response.Impact)
	foundAccessCheck := false
	for _, check := range response.Impact.Checks {
		if check.Name != "target_runtime_access" {
			continue
		}
		foundAccessCheck = true
		testkit.Requiref(t, !(check.Pass || !strings.Contains(check.Message, "not visible")), "unexpected access check: %+v", check)
	}
	if !foundAccessCheck {
		t.Fatalf("expected target_runtime_access check, got %+v", response.Impact.Checks)
	}
}

func TestMigrateAppDryRunRejectsManifestOnlyTrackedImage(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Image Integrity Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	source, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil))(t)
	target, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	imageRef := "registry.example/demo:latest"
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: imageRef, RuntimeID: source.ID, Replicas: 1}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        imageRef,
		CanonicalDigest: "sha256:" + strings.Repeat("a", 64),
		LifecycleState:  model.ImageLifecycleAvailable,
	})), "upsert manifest-only image")

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": target.ID, "dry_run": true})
	mustStatus(t, recorder, http.StatusOK)
	var response struct {
		Impact model.AppMoveImpact `json:"impact"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, !response.Impact.Pass, "expected manifest-only image to block move, got %+v", response.Impact)
	found := false
	for _, check := range response.Impact.Checks {
		if check.Name != "image_blob_integrity" {
			continue
		}
		found = true
		testkit.Requiref(t, !(check.Pass || !strings.Contains(check.Message, "config/layer")), "unexpected image integrity check: %+v", check)
	}
	if !found {
		t.Fatalf("expected image_blob_integrity check, got %+v", response.Impact.Checks)
	}
}

func TestMigrateAppRejectsUnlocalizedManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Dependency Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	source, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil))(t)
	target, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: source.ID,
		Replicas:  1,
		Postgres:  &model.AppPostgresSpec{Database: "demo", User: "demo", Password: "secret", ServiceName: "demo-postgres", RuntimeID: source.ID},
	}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	dryRun := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": target.ID, "dry_run": true})
	mustStatus(t, dryRun, http.StatusOK)
	testkit.Requiref(t, strings.Contains(dryRun.Body.String(), "managed Postgres must be localized"), "expected localization dependency in dry-run, got %s", dryRun.Body.String())

	actual := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": target.ID})
	mustStatus(t, actual, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(actual.Body.String(), "managed Postgres must be localized"), "expected actionable localization error, got %s", actual.Body.String())
}

func TestMigrateAppRejectsStatefulFailoverBlockers(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Migrate Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	runtimeObj, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: runtimeObj.ID,
		Replicas:  1,
		Workspace: &model.AppWorkspaceSpec{MountPath: "/workspace"},
		Postgres:  &model.AppPostgresSpec{Database: "demo"},
	}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": "runtime_owned_1"})
	mustStatus(t, recorder, http.StatusBadRequest)
	body := recorder.Body.String()
	for _, want := range []string{"live transfer is blocked by persistent storage", "replicated operator-backed storage before failover"} {
		testkit.Requiref(t, strings.Contains(body, want), "expected response to contain %q, got %s", want, body)
	}
}

func TestMigrateAppRequiresManagedPostgresLocalization(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Migrate Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: sourceRuntime.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo"}}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "managed Postgres must be localized"), "expected localization dependency response, got %s", recorder.Body.String())
	ops := testkit.Must(s.ListOperationsByApp(tenant.ID, true, app.ID))(t)
	testkit.Requiref(t, len(ops) == 0, "expected no app operation before database localization, got %+v", ops)
}

func TestCreateAppRejectsSharedProjectRWXPersistentStorage(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Migrate Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, err = s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode:          model.AppPersistentStorageModeSharedProjectRWX,
			StorageSize:   "1Gi",
			Mounts:        []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}},
			SharedSubPath: "argus/sessions/demo",
		},
	})
	testkit.Requiref(t, errors.Is(err, store.ErrInvalidInput), "expected invalid input for disabled shared_project_rwx, got %v", err)
}

func TestMigrateAppAllowsMovableRWOPersistentStorage(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Migrate Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mode:             model.AppPersistentStorageModeMovableRWO,
			StorageClassName: "fast-rwo",
			StorageSize:      "1Gi",
			Mounts:           []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/workspace"}},
		},
	}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusAccepted)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "\"operation\""), "expected operation response body, got %s", recorder.Body.String())
}

func TestMigrateAppRejectsExternalRuntimeForManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Migrate Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-external-1", model.RuntimeTypeExternalOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.migrate"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: sourceRuntime.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo"}}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "invalid input"), "expected invalid input response body, got %s", recorder.Body.String())
}

func TestMigrateAppRecoversFailedImportedAppBaseline(t *testing.T) {
	t.Parallel()

	s, server, _, app, recoveredImage, recoveredSource := setupFailedImportedAppRecoveryServer(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(app.TenantID, "tenant-vps-1", model.RuntimeTypeExternalOwned, "https://vps.example.com", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, app.TenantID, "tenant-admin", []string{"app.write", "app.migrate"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusAccepted)

	ops := testkit.Must(s.ListOperationsByApp(app.TenantID, false, app.ID))(t)

	var migrateOp model.Operation
	found := false
	for _, op := range ops {
		if op.Type != model.OperationTypeMigrate || op.Status != model.OperationStatusPending {
			continue
		}
		migrateOp = op
		found = true
	}
	testkit.Require(t, found, "expected pending migrate operation")
	testkit.Require(t, migrateOp.DesiredSpec != nil, "expected migrate operation desired spec")
	testkit.Require(t, migrateOp.DesiredSource != nil, "expected migrate operation desired source")
	if got := migrateOp.DesiredSpec.Image; got != recoveredImage {
		t.Fatalf("expected recovered image %q, got %q", recoveredImage, got)
	}
	if got := migrateOp.DesiredSpec.RuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected desired runtime %q, got %q", targetRuntime.ID, got)
	}
	if got := migrateOp.TargetRuntimeID; got != targetRuntime.ID {
		t.Fatalf("expected target runtime %q, got %q", targetRuntime.ID, got)
	}
	if got := migrateOp.DesiredSource.ResolvedImageRef; got != recoveredSource.ResolvedImageRef {
		t.Fatalf("expected recovered source image ref %q, got %q", recoveredSource.ResolvedImageRef, got)
	}
}

func TestMigrateAppOfflineDedicatedVolumeKeepsSourceAndStoppedState(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "offline-test")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	source, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil))(t)
	target, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, key := mustCreateAPIKey(t, s, tenant.ID, "migrator", []string{"app.migrate", "app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
		Image: "example.test/worker:v1", RuntimeID: source.ID, Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeDedicatedPVC, StorageClassName: "source-local", StorageSize: "10Gi", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}},
	}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertImage(model.Image{TenantID: tenant.ID, AppID: app.ID, ImageRef: app.Spec.Image, CanonicalDigest: "sha256:" + strings.Repeat("a", 64), LifecycleState: model.ImageLifecycleAvailable})))
	stopped := app.Spec
	stopped.Replicas = 0
	app = testkit.Must(s.SyncObservedManagedAppBaseline(app.ID, stopped, nil))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	path := "/v1/apps/" + app.ID + "/migrate"
	request := map[string]any{"target_runtime_id": target.ID, "offline_storage_class_name": "target-network", "dry_run": true}
	rec := mustJSONRequest(t, server, http.MethodPost, path, key, request, http.StatusOK)
	var preflight struct {
		Impact model.AppMoveImpact `json:"impact"`
	}
	mustNoErr(t, json.Unmarshal(rec.Body.Bytes(), &preflight))
	testkit.Requiref(t, preflight.Impact.Pass, "offline preflight blocked: %+v", preflight.Impact)
	unchanged := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Require(t, !(unchanged.Spec.PersistentStorage.Mode != model.AppPersistentStorageModeDedicatedPVC || unchanged.Spec.PersistentStorage.StorageClassName != "source-local"), "dry run changed source volume")
	request["dry_run"] = false
	rec = mustJSONRequest(t, server, http.MethodPost, path, key, request, http.StatusAccepted)
	rec = mustJSONRequest(t, server, http.MethodPost, path, key, request, http.StatusAccepted)
	ops := testkit.Must(s.ListOperationsByApp(tenant.ID, false, app.ID))(t)
	testkit.Requiref(t, !(len(ops) != 1 || ops[0].DesiredSpec == nil), "expected one operation: %+v", ops)
	desired := ops[0].DesiredSpec
	testkit.Requiref(t, !(desired.Replicas != 0 || desired.PersistentStorage.Mode != model.AppPersistentStorageModeMovableRWO || desired.PersistentStorage.StorageClassName != "target-network" || desired.PersistentStorage.StorageSize != "10Gi"), "unexpected desired state: %+v", desired)
	unchanged = testkit.Must(s.GetApp(app.ID))(t)
	testkit.Require(t, !(unchanged.Spec.RuntimeID != source.ID || unchanged.Spec.PersistentStorage.StorageClassName != "source-local"), "queued operation changed source app")
}

func TestMigrateAppOfflineVolumeRejectsRunningApp(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "offline-test")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	source, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil))(t)
	target, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, key := mustCreateAPIKey(t, s, tenant.ID, "migrator", []string{"app.migrate"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
		Image: "example.test/worker:v1", RuntimeID: source.ID, Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeDedicatedPVC, StorageClassName: "source-local", StorageSize: "1Gi", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}},
	}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/migrate", key, map[string]any{"target_runtime_id": target.ID, "offline_storage_class_name": "target-network", "dry_run": true}, http.StatusBadRequest)
}
