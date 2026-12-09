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
				if _, err := stateStore.CreateOperation(model.Operation{
					TenantID:  app.TenantID,
					Type:      model.OperationTypeDatabaseSuspend,
					AppID:     app.ID,
					ServiceID: service.ID,
				}); err != nil {
					t.Fatalf("create active suspend: %v", err)
				}
			},
		},
		{
			name: "persisted suspended database",
			prepare: func(t *testing.T, stateStore *Store, app model.App, service model.BackingService) {
				t.Helper()
				op, err := stateStore.CreateOperation(model.Operation{
					TenantID:  app.TenantID,
					Type:      model.OperationTypeDatabaseSuspend,
					AppID:     app.ID,
					ServiceID: service.ID,
				})
				mustNoErr(t, err)
				if _, err := stateStore.CompleteManagedOperation(op.ID, "", "database suspended"); err != nil {
					t.Fatalf("complete suspend: %v", err)
				}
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
			jobs, err := stateStore.ListAppDatabaseImportJobs(app.ID)
			mustNoErr(t, err)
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
				if _, err := stateStore.ClaimAppDatabaseImportJob(job.ID); err != nil {
					t.Fatalf("claim database import job: %v", err)
				}
			}
			_, err = stateStore.CreateOperation(model.Operation{
				TenantID:  app.TenantID,
				Type:      model.OperationTypeDatabaseSuspend,
				AppID:     app.ID,
				ServiceID: service.ID,
			})
			testkit.Requiref(t, errors.Is(err, ErrManagedPostgresImportInProgressConflict), "suspend error = %v, want actionable import-in-progress conflict", err)
			if !strings.Contains(err.Error(), ManagedPostgresImportInProgressConflictMessage) {
				t.Fatalf("suspend conflict = %q, want stable message %q", err.Error(), ManagedPostgresImportInProgressConflictMessage)
			}
		})
	}
}

func appDatabaseImportLifecycleFixture(t *testing.T) (*Store, model.App, model.BackingService, model.SourceUpload) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Database Import Lifecycle")
	if _, err := stateStore.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    4000,
		MemoryMebibytes:  8192,
		StorageGibibytes: 20,
	}); err != nil {
		t.Fatalf("raise tenant billing cap: %v", err)
	}
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "database-import", "", model.AppSpec{
		Image:     "ghcr.io/example/database-import:latest",
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
		Postgres: &model.AppPostgresSpec{
			Database:    "database_import",
			User:        "importer",
			Password:    "test-only-password",
			StorageSize: "1Gi",
		},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(app.BackingServices) == 1, "expected one owned managed postgres, got %+v", app.BackingServices)
	zero := 0
	scale, err := stateStore.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeScale,
		AppID:           app.ID,
		DesiredReplicas: &zero,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperation(scale.ID, "", "disabled for database import lifecycle test"); err != nil {
		t.Fatalf("complete app disable: %v", err)
	}
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	upload, err := stateStore.CreateSourceUpload(tenant.ID, "dump.sql", "application/sql", []byte("select 1;"))
	mustNoErr(t, err)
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
