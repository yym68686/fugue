package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestManagedOperationStageDoesNotChangeAppStateOrSupersedeCancellation(t *testing.T) {
	s, app, op := finalizationFixture(t)
	ctx := context.Background()
	message := model.OperationResultCanonicalEdgeConfirmation
	mustNoErr(t, s.RecordManagedOperationStage(ctx, op, message))
	current, err := s.GetOperation(op.ID)
	testkit.Requiref(t, !(err != nil || current.Status != model.OperationStatusRunning || current.ResultMessage != message), "running stage not visible: %s %s %v", current.Status, current.ResultMessage, err)
	latest, err := s.GetApp(app.ID)
	testkit.Require(t, !(err != nil || !app.UpdatedAt.Equal(latest.UpdatedAt) || app.Status.LastMessage != latest.Status.LastMessage), "operation stage rewrote app status", err)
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
	tenant := mustCreateTenant(t, s, "Recovery Tenant")
	project := mustCreateProject(t, s, tenant.ID, "recovery", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:previous", Replicas: 1})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Image = "registry.example/service:next"
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &desired})
	mustNoErr(t, err)
	op, ok, err := s.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !ok), err)
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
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
			testkit.Require(t, !(cancel && !errors.Is(err, ErrConflict)), "cancelled task overwritten", err)
			testkit.Require(t, !(!cancel && err != nil), err)
			current, _ := s.GetOperation(op.ID)
			testkit.Require(t, !(cancel && current.Status != model.OperationStatusCanceled), current.Status)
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
	mustNoErr(t, validateOperationFinalization(observed, current, guard))
	s.UpdateOperationProgress(op.ID, "still alive")
	if _, err := s.FailManagedOperationGuarded(op, "actual failure"); err != nil {
		t.Fatal(err)
	}
}
func TestOperationStartedAtDurablePrecision(t *testing.T) {
	a := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	b := a.Truncate(time.Microsecond).In(time.FixedZone("offset", 3600))
	testkit.Require(t, sameOperationStartedAt(&a, &b), "PostgreSQL precision incorrectly fenced current worker")
	b = b.Add(time.Microsecond)
	testkit.Require(t, !sameOperationStartedAt(&a, &b), "different attempt accepted")
}

func TestGuardedFinalizationPostgres(t *testing.T) {
	s := platformStatePostgresFixture(t)
	tenant := mustCreateTenant(t, s, "Operation recovery")
	project := mustCreateProject(t, s, tenant.ID, "recovery", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Env: map[string]string{"CONFIG": "retain"}})
	mustNoErr(t, err)
	next := *cloneAppSpec(&app.Spec)
	next.Image = "registry.example/service:next"
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &next})
	mustNoErr(t, err)
	op, claimed, err := s.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !claimed), err)
	baseline, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	if _, err = s.CompleteManagedOperationGuarded(op, &baseline, "", "runtime verified", &next, nil, nil); err != nil {
		t.Fatal(err)
	}
	persisted, err := s.GetApp(app.ID)
	testkit.Requiref(t, !(err != nil || persisted.Spec.Image != next.Image || persisted.Spec.Env["CONFIG"] != "retain"), "bad completion: %v %+v", err, persisted.Spec)
	if _, err = s.FailManagedOperationGuarded(op, "late failure"); !errors.Is(err, ErrConflict) {
		t.Fatal("completed task overwritten", err)
	}
	next.Image = "registry.example/service:another"
	op, err = s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &next})
	mustNoErr(t, err)
	op, claimed, err = s.TryClaimPendingOperation(op.ID)
	testkit.Require(t, !(err != nil || !claimed), err)
	baseline, err = s.GetApp(app.ID)
	mustNoErr(t, err)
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
