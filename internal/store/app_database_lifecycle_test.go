package store

import (
	"errors"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppDatabaseImportRejectsSuspendedOrSuspendingManagedPostgres(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name    string
		prepare func(*testing.T, *Store, model.App, model.BackingService)
	}{
		{
			name: "active suspend operation",
			prepare: func(t *testing.T, stateStore *Store, app model.App, service model.BackingService) {
				t.Helper()
				testkit.NoErr(t, testkit.Err(stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDatabaseSuspend, AppID: app.ID, ServiceID: service.ID})), "create active suspend")
			},
		},
		{
			name: "persisted suspended database",
			prepare: func(t *testing.T, stateStore *Store, app model.App, service model.BackingService) {
				t.Helper()
				op := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDatabaseSuspend, AppID: app.ID, ServiceID: service.ID}))(t)
				testkit.NoErr(t, testkit.Err(stateStore.CompleteManagedOperation(op.ID, "", "database suspended")), "complete suspend")
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			stateStore, app, service, upload := appDatabaseImportLifecycleFixture(t)
			testCase.prepare(t, stateStore, app, service)

			if err := stateStore.ValidateAppDatabaseImportRunnable(app.ID); !errors.Is(err, ErrManagedPostgresDatabaseImportConflict) {
				t.Fatalf("ValidateAppDatabaseImportRunnable error = %v, want managed postgres import conflict", err)
			}
			_, err := stateStore.CreateAppDatabaseImportJob(appDatabaseImportLifecycleJob(app, upload))
			testkit.Requiref(t, errors.Is(err, ErrManagedPostgresDatabaseImportConflict), "CreateAppDatabaseImportJob error = %v, want managed postgres import conflict", err)
			jobs := testkit.Must(stateStore.ListAppDatabaseImportJobs(app.ID))(t)
			testkit.Requiref(t, len(jobs) == 0, "blocked create persisted jobs: %+v", jobs)
		})
	}
}

func TestManagedPostgresSuspendReturnsActionableConflictForActiveDatabaseImport(t *testing.T) {
	t.Parallel()

	for _, claim := range []bool{false, true} {
		name := "pending"
		if claim {
			name = "running"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stateStore, app, service, upload := appDatabaseImportLifecycleFixture(t)
			job, err := stateStore.CreateAppDatabaseImportJob(appDatabaseImportLifecycleJob(app, upload))
			mustNoErr(t, err)
			if claim {
				testkit.NoErr(t, testkit.Err(stateStore.ClaimAppDatabaseImportJob(job.ID)), "claim database import job")
			}
			_, err = stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDatabaseSuspend, AppID: app.ID, ServiceID: service.ID})
			testkit.Requiref(t, errors.Is(err, ErrManagedPostgresImportInProgressConflict), "suspend error = %v, want actionable import-in-progress conflict", err)
			testkit.Requiref(t, strings.Contains(err.Error(), ManagedPostgresImportInProgressConflictMessage), "suspend conflict = %q, want stable message %q", err.Error(), ManagedPostgresImportInProgressConflictMessage)
		})
	}
}

func appDatabaseImportLifecycleFixture(t *testing.T) (*Store, model.App, model.BackingService, model.SourceUpload) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Database Import Lifecycle")
	testkit.NoErr(t, testkit.Err(stateStore.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: 20})), "raise tenant billing cap")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "database-import", "", model.AppSpec{
		Image:     "ghcr.io/example/database-import:latest",
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
		Postgres:  &model.AppPostgresSpec{Database: "database_import", User: "importer", Password: "test-only-password", StorageSize: "1Gi"},
	}))(t)
	testkit.Requiref(t, len(app.BackingServices) == 1, "expected one owned managed postgres, got %+v", app.BackingServices)
	zero := 0
	scale := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeScale, AppID: app.ID, DesiredReplicas: &zero}))(t)
	testkit.NoErr(t, testkit.Err(stateStore.CompleteManagedOperation(scale.ID, "", "disabled for database import lifecycle test")), "complete app disable")
	app = testkit.Must(stateStore.GetApp(app.ID))(t)
	upload := testkit.Must(stateStore.CreateSourceUpload(tenant.ID, "dump.sql", "application/sql", []byte("select 1;")))(t)
	return stateStore, app, app.BackingServices[0], upload
}

func appDatabaseImportLifecycleJob(app model.App, upload model.SourceUpload) model.AppDatabaseImportJob {
	return model.AppDatabaseImportJob{
		AppID:                app.ID,
		TenantID:             app.TenantID,
		SourceUploadID:       upload.ID,
		SourceUploadFilename: upload.Filename,
		SourceUploadSHA256:   upload.SHA256,
		Format:               model.AppDatabaseImportFormatSQL,
		Status:               model.OperationStatusPending,
	}
}
