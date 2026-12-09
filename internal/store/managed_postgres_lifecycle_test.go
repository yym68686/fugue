package store

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestManagedPostgresSuspendResumePersistsOnlyAfterCompletion(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Postgres Lifecycle")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: 20})), "raise billing cap")
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
		Postgres: &model.AppPostgresSpec{
			Database:    "demo",
			User:        "demo",
			Password:    "secret",
			StorageSize: "1Gi",
			Resources:   &model.ResourceSpec{CPUMilliCores: 750, MemoryMebibytes: 1024},
		},
	}))(t)
	serviceID := app.BackingServices[0].ID

	zero := 0
	scale := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeScale, AppID: app.ID, DesiredReplicas: &zero}))(t)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(scale.ID, "", "disabled")), "complete disable operation")
	baseline := testkit.Must(s.GetApp(app.ID))(t)

	suspend := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDatabaseSuspend, AppID: app.ID, ServiceID: serviceID}))(t)
	if suspend.DesiredSpec == nil || suspend.DesiredSpec.Postgres == nil || !suspend.DesiredSpec.Postgres.Suspended {
		t.Fatalf("expected suspended desired postgres spec, got %+v", suspend.DesiredSpec)
	}
	testkit.Requiref(t, !(suspend.ServiceID != serviceID || suspend.TargetRuntimeID != model.DefaultManagedRuntimeID), "unexpected lifecycle target: %+v", suspend)
	assertPostgresSuspended(t, s, serviceID, false)
	queuedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, !(queuedApp.Status.Phase != baseline.Status.Phase || queuedApp.Status.LastOperationID != baseline.Status.LastOperationID), "database lifecycle must preserve app status while pending: before=%+v after=%+v", baseline.Status, queuedApp.Status)
	testkit.NoErr(t, testkit.Err(s.FailOperation(suspend.ID, "runtime did not confirm hibernation")), "fail suspend operation")
	assertPostgresSuspended(t, s, serviceID, false)

	suspend = testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDatabaseSuspend, AppID: app.ID, ServiceID: serviceID}))(t)
	maliciousCompletion := baseline.Spec
	maliciousCompletion.Image = "ghcr.io/attacker/replaced:latest"
	maliciousCompletion.Replicas = 9
	maliciousCompletion.RuntimeID = "runtime_attacker"
	maliciousCompletion.Env = map[string]string{"MUTATED": "true"}
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperationWithResult(suspend.ID, "", "database suspended", &maliciousCompletion, &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "attacker/image"})), "complete suspend operation")
	assertPostgresSuspended(t, s, serviceID, true)
	afterSuspend := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, reflect.DeepEqual(afterSuspend.Spec, baseline.Spec), "lifecycle completion changed app spec: before=%+v after=%+v", baseline.Spec, afterSuspend.Spec)
	if afterSuspend.Source != nil || afterSuspend.BuildSource != nil || afterSuspend.OriginSource != nil {
		t.Fatalf("lifecycle completion changed app source state: %+v", afterSuspend.Source)
	}

	commitment := testkit.Must(s.GetTenantResourceCommitment(tenant.ID))(t)
	testkit.Requiref(t, !(commitment.CPUMilliCores != 0 || commitment.MemoryMebibytes != 0), "suspended database must not reserve compute, got %+v", commitment)
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{StorageGibibytes: 1})), "lower cap to retained storage")
	if _, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDatabaseResume, AppID: app.ID, ServiceID: serviceID}); !errors.Is(err, ErrBillingCapExceeded) {
		t.Fatalf("expected resume projection to enforce compute cap, got %v", err)
	}
	assertPostgresSuspended(t, s, serviceID, true)

	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 1000, MemoryMebibytes: 2048, StorageGibibytes: 1})), "raise cap for resume")
	resume := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDatabaseResume, AppID: app.ID, ServiceID: serviceID}))(t)
	assertPostgresSuspended(t, s, serviceID, true)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(resume.ID, "", "database resumed")), "complete resume operation")
	assertPostgresSuspended(t, s, serviceID, false)
}

func TestAdoptOrphanManagedAppRestoresExactResourceIDsDisabledAndIdempotent(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Orphan Adoption")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 2000, MemoryMebibytes: 4096, StorageGibibytes: 50})), "raise billing cap")
	original := testkit.Must(s.CreateAppWithRoute(tenant.ID, project.ID, "orphan-demo", "retained data", model.AppSpec{
		Image:     "ghcr.io/example/orphan:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
		Postgres:  &model.AppPostgresSpec{Database: "orphan_demo", User: "orphan_demo", Password: "preserved-secret"},
	}, model.AppRoute{Hostname: "orphan.example.com", PathPrefix: "/"}))(t)
	snapshot := cloneOrphanAdoptedApp(original)
	observed := time.Now().UTC()
	snapshot.BackingServices[0].RuntimeStatus = &model.BackingServiceRuntimeStatus{Phase: "active", ReadyInstances: 1, DesiredInstances: 1}
	snapshot.BackingServices[0].CurrentRuntimeStartedAt = &observed
	snapshot.BackingServices[0].CurrentRuntimeReadyAt = &observed
	if _, _, err := s.AdoptOrphanManagedApp(snapshot); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected active app takeover to be rejected, got %v", err)
	}

	deleteOp := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDelete, AppID: original.ID}))(t)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperation(deleteOp.ID, "", "deleted")), "complete delete operation")
	if _, err := s.GetApp(original.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted app to be absent, got %v", err)
	}

	invisible := cloneOrphanAdoptedApp(snapshot)
	invisible.Spec.RuntimeID = "runtime_missing"
	invisible.BackingServices[0].Spec.Postgres.RuntimeID = "runtime_missing"
	if _, _, err := s.AdoptOrphanManagedApp(invisible); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected invisible runtime takeover to be rejected, got %v", err)
	}
	if _, err := s.GetBackingService(original.BackingServices[0].ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed takeover must not partially restore service, got %v", err)
	}

	nameConflict := testkit.Must(s.CreateBackingService(tenant.ID, project.ID, original.BackingServices[0].Name, "name conflict", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{Database: "conflict", User: "conflict", Password: "conflict-secret", RuntimeID: model.DefaultManagedRuntimeID},
	}))(t)
	if _, _, err := s.AdoptOrphanManagedApp(snapshot); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected backing service conflict to reject takeover, got %v", err)
	}
	if _, err := s.GetApp(original.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("conflicting takeover must roll back tombstone restoration, got %v", err)
	}
	if _, err := s.GetBackingService(original.BackingServices[0].ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("conflicting takeover must not partially restore service, got %v", err)
	}
	testkit.NoErr(t, testkit.Err(s.DeleteBackingService(nameConflict.ID)), "remove test name conflict")

	adopted, already := testkit.Must2(s.AdoptOrphanManagedApp(snapshot))(t)
	testkit.Require(t, !already, "first adoption must not report already adopted")
	testkit.Requiref(t, !(adopted.ID != original.ID || adopted.Name != original.Name || adopted.Spec.Replicas != 0), "unexpected adopted app identity/state: %+v", adopted)
	if adopted.Route != nil || adopted.Status.Phase != "disabled" || adopted.Status.CurrentReplicas != 0 {
		t.Fatalf("adopted app must remain non-serving: route=%+v status=%+v", adopted.Route, adopted.Status)
	}
	testkit.Requiref(t, !(len(adopted.BackingServices) != 1 || adopted.BackingServices[0].ID != original.BackingServices[0].ID), "backing service ID was not restored: %+v", adopted.BackingServices)
	service := adopted.BackingServices[0]
	testkit.Requiref(t, !(service.OwnerAppID != original.ID || service.RuntimeStatus != nil || service.CurrentRuntimeStartedAt != nil || service.CurrentRuntimeReadyAt != nil), "expected ownership restored and observed fields cleared: %+v", service)
	testkit.Require(t, !(service.Spec.Postgres == nil || service.Spec.Postgres.Password != "preserved-secret"), "managed postgres credential was not preserved")
	testkit.Requiref(t, !(len(adopted.Bindings) != 1 || adopted.Bindings[0].ID != original.Bindings[0].ID), "binding ID was not restored: %+v", adopted.Bindings)
	testkit.Require(t, adopted.Bindings[0].Env["DB_PASSWORD"] == "preserved-secret", "binding was not rebuilt from the retained postgres credential")

	repeated, already := testkit.Must2(s.AdoptOrphanManagedApp(snapshot))(t)
	testkit.Requiref(t, !(!already || repeated.ID != adopted.ID), "expected exact repeat to be idempotent, already=%v app=%+v", already, repeated)
	verified := testkit.Must(s.VerifyAdoptedOrphanManagedApp(snapshot))(t)
	testkit.Requiref(t, !(verified.ID != adopted.ID || len(verified.BackingServices) != 1 || len(verified.Bindings) != 1), "unexpected verified orphan state: %+v", verified)

	conflicting := cloneOrphanAdoptedApp(snapshot)
	conflicting.BackingServices[0].Spec.Postgres.Password = "different-secret"
	if _, err := s.VerifyAdoptedOrphanManagedApp(conflicting); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflicting verification to fail without writes, got %v", err)
	}
	if _, _, err := s.AdoptOrphanManagedApp(conflicting); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflicting takeover to be rejected, got %v", err)
	}
}

func TestPrepareOrphanManagedAppAdoptionRejectsUnsafeSnapshots(t *testing.T) {
	t.Parallel()

	base := model.App{
		ID:        "app_orphan",
		TenantID:  "tenant_orphan",
		ProjectID: "project_orphan",
		Name:      "orphan",
		Spec:      model.AppSpec{Image: "ghcr.io/example/orphan:latest", Replicas: 0, RuntimeID: model.DefaultManagedRuntimeID},
		BackingServices: []model.BackingService{{
			ID:          "service_orphan",
			TenantID:    "tenant_orphan",
			ProjectID:   "project_orphan",
			OwnerAppID:  "app_orphan",
			Name:        "orphan-postgres",
			Type:        model.BackingServiceTypePostgres,
			Provisioner: model.BackingServiceProvisionerManaged,
			Status:      model.BackingServiceStatusActive,
			Spec:        model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "orphan", User: "orphan", Password: "preserved-secret", RuntimeID: model.DefaultManagedRuntimeID}},
		}},
		Bindings: []model.ServiceBinding{{ID: "binding_orphan", TenantID: "tenant_orphan", AppID: "app_orphan", ServiceID: "service_orphan", Alias: "postgres"}},
	}

	tests := []struct {
		name   string
		mutate func(*model.App)
	}{
		{name: "service tenant mismatch", mutate: func(app *model.App) { app.BackingServices[0].TenantID = "tenant_other" }},
		{name: "service project mismatch", mutate: func(app *model.App) { app.BackingServices[0].ProjectID = "project_other" }},
		{name: "owner mismatch", mutate: func(app *model.App) { app.BackingServices[0].OwnerAppID = "app_other" }},
		{name: "unmanaged service", mutate: func(app *model.App) { app.BackingServices[0].Provisioner = "external" }},
		{name: "missing database password", mutate: func(app *model.App) { app.BackingServices[0].Spec.Postgres.Password = "" }},
		{name: "binding id missing", mutate: func(app *model.App) { app.Bindings[0].ID = "" }},
		{name: "binding app mismatch", mutate: func(app *model.App) { app.Bindings[0].AppID = "app_other" }},
		{name: "binding service mismatch", mutate: func(app *model.App) { app.Bindings[0].ServiceID = "service_other" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			snapshot := cloneOrphanAdoptedApp(base)
			test.mutate(&snapshot)
			if _, err := prepareOrphanManagedAppAdoption(snapshot, time.Now().UTC()); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("expected unsafe snapshot to be rejected, got %v", err)
			}
		})
	}
	standalone := cloneOrphanAdoptedApp(base)
	standalone.BackingServices[0].OwnerAppID = ""
	prepared := testkit.Must(prepareOrphanManagedAppAdoption(standalone, time.Now().UTC()))(t)
	if got := prepared.Services[0].OwnerAppID; got != base.ID {
		t.Fatalf("expected explicit adoption to take service ownership as %q, got %q", base.ID, got)
	}
}

func assertPostgresSuspended(t *testing.T, s *Store, serviceID string, want bool) {
	t.Helper()
	service := testkit.Must(s.GetBackingService(serviceID))(t)
	if service.Spec.Postgres == nil || service.Spec.Postgres.Suspended != want {
		t.Fatalf("expected postgres suspended=%v, got %+v", want, service.Spec.Postgres)
	}
}
