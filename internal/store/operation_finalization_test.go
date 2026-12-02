package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"testing"
	"time"
)

func TestManagedOperationStageDoesNotChangeAppStateOrSupersedeCancellation(t *testing.T) {
	s, app, op := finalizationFixture(t)
	ctx := context.Background()
	message := model.OperationResultCanonicalEdgeConfirmation
	if err := s.RecordManagedOperationStage(ctx, op, message); err != nil {
		t.Fatal(err)
	}
	current, err := s.GetOperation(op.ID)
	if err != nil || current.Status != model.OperationStatusRunning || current.ResultMessage != message {
		t.Fatalf("running stage not visible: %s %s %v", current.Status, current.ResultMessage, err)
	}
	latest, err := s.GetApp(app.ID)
	if err != nil || !app.UpdatedAt.Equal(latest.UpdatedAt) || app.Status.LastMessage != latest.Status.LastMessage {
		t.Fatal("operation stage rewrote app status", err)
	}
	if _, err := cancelOperationForTest(s, current, "user cancelled"); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordManagedOperationStage(ctx, op, message); !errors.Is(err, ErrConflict) {
		t.Fatal("late stage update accepted", err)
	}
}

func finalizationFixture(t *testing.T) (*Store, model.App, model.Operation) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	if err := s.Init(); err != nil {
		t.Fatal(err)
	}
	tenant, err := s.CreateTenant("Recovery Tenant")
	if err != nil {
		t.Fatal(err)
	}
	project, err := s.CreateProject(tenant.ID, "recovery", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:previous", Replicas: 1})
	if err != nil {
		t.Fatal(err)
	}
	desired := app.Spec
	desired.Image = "registry.example/service:next"
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &desired})
	if err != nil {
		t.Fatal(err)
	}
	op, ok, err := s.TryClaimPendingOperation(op.ID)
	if err != nil || !ok {
		t.Fatal(err)
	}
	app, err = s.GetApp(app.ID)
	if err != nil {
		t.Fatal(err)
	}
	return s, app, op
}
func TestGuardedFinalizationCompletesAndNeverOverwritesCancellation(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "ready", true: "cancelled"}[cancel], func(t *testing.T) {
			s, app, op := finalizationFixture(t)
			if cancel {
				if _, err := cancelOperationForTest(s, op, "user cancelled"); err != nil {
					t.Fatal(err)
				}
			}
			_, err := s.CompleteManagedOperationGuarded(op, &app, "", "observed ready", op.DesiredSpec, nil, nil)
			if cancel && !errors.Is(err, ErrConflict) {
				t.Fatal("cancelled task overwritten", err)
			}
			if !cancel && err != nil {
				t.Fatal(err)
			}
			current, _ := s.GetOperation(op.ID)
			if cancel && current.Status != model.OperationStatusCanceled {
				t.Fatal(current.Status)
			}
			if _, err = s.FailManagedOperationGuarded(op, "late failure"); !errors.Is(err, ErrConflict) {
				t.Fatal("late failure overwrote terminal", err)
			}
		})
	}
}

func TestFinalizationGuardIgnoresProgressAndObservationButPreservesBackingIntent(t *testing.T) {
	s, app, op := finalizationFixture(t)
	current := app
	now := time.Now()
	app.BackingServices = []model.BackingService{{ID: "database", Spec: model.BackingServiceSpec{}, CurrentRuntimeReadyAt: &now}}
	current.BackingServices = []model.BackingService{{ID: "database", Spec: model.BackingServiceSpec{}}}
	guard := &operationFinalizationGuard{Operation: op, App: &app}
	observed := op
	observed.UpdatedAt = time.Now().Add(time.Second)
	observed.ResultMessage = "still alive"
	if err := validateOperationFinalization(observed, current, guard); err != nil {
		t.Fatal(err)
	}
	s.UpdateOperationProgress(op.ID, "still alive")
	if _, err := s.FailManagedOperationGuarded(op, "actual failure"); err != nil {
		t.Fatal(err)
	}
}
func TestOperationStartedAtDurablePrecision(t *testing.T) {
	a := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	b := a.Truncate(time.Microsecond).In(time.FixedZone("offset", 3600))
	if !sameOperationStartedAt(&a, &b) {
		t.Fatal("PostgreSQL precision incorrectly fenced current worker")
	}
	b = b.Add(time.Microsecond)
	if sameOperationStartedAt(&a, &b) {
		t.Fatal("different attempt accepted")
	}
}

func TestGuardedFinalizationPostgres(t *testing.T) {
	s := platformStatePostgresFixture(t)
	tenant, err := s.CreateTenant("Operation recovery")
	if err != nil {
		t.Fatal(err)
	}
	project, err := s.CreateProject(tenant.ID, "recovery", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Env: map[string]string{"CONFIG": "retain"}})
	if err != nil {
		t.Fatal(err)
	}
	next := *cloneAppSpec(&app.Spec)
	next.Image = "registry.example/service:next"
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &next})
	if err != nil {
		t.Fatal(err)
	}
	op, claimed, err := s.TryClaimPendingOperation(op.ID)
	if err != nil || !claimed {
		t.Fatal(err)
	}
	baseline, err := s.GetApp(app.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.CompleteManagedOperationGuarded(op, &baseline, "", "runtime verified", &next, nil, nil); err != nil {
		t.Fatal(err)
	}
	persisted, err := s.GetApp(app.ID)
	if err != nil || persisted.Spec.Image != next.Image || persisted.Spec.Env["CONFIG"] != "retain" {
		t.Fatalf("bad completion: %v %+v", err, persisted.Spec)
	}
	if _, err = s.FailManagedOperationGuarded(op, "late failure"); !errors.Is(err, ErrConflict) {
		t.Fatal("completed task overwritten", err)
	}
	next.Image = "registry.example/service:another"
	op, err = s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &next})
	if err != nil {
		t.Fatal(err)
	}
	op, claimed, err = s.TryClaimPendingOperation(op.ID)
	if err != nil || !claimed {
		t.Fatal(err)
	}
	baseline, err = s.GetApp(app.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec(`UPDATE fugue_apps SET spec_json=jsonb_set(spec_json,'{env,CONFIG}','"changed"') WHERE id=$1`, app.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CompleteManagedOperationGuarded(op, &baseline, "", "stale observation", &next, nil, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("configuration fence failed", err)
	}
	if _, err = cancelOperationForTest(s, op, "user cancelled"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.FailManagedOperationGuarded(op, "late failure"); !errors.Is(err, ErrConflict) {
		t.Fatal("cancellation overwritten", err)
	}
}
