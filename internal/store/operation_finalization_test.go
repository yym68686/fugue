package store

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"net"
	"testing"
	"time"
)

func TestManagedOperationStageDoesNotChangeAppStateOrSupersedeCancellation(t *testing.T) {
	s, app, op := finalizationFixture(t)
	ctx := context.Background()
	message := "observing the final route"
	mustNoErr(t, s.RecordManagedOperationStage(ctx, op, model.WaitCanonicalEdge, message))
	current, err := s.GetOperation(op.ID)
	mustNoErr(t, err)
	if current.Status != model.OperationStatusRunning || current.ResultMessage != message || !model.OperationObservingCanonicalEdgeConfirmation(current) || current.RetryAt != nil {
		t.Fatalf("unexpected running observation: %+v", current.OperationWait)
	}
	latest, err := s.GetApp(app.ID)
	testkit.Require(t, !(err != nil || !app.UpdatedAt.Equal(latest.UpdatedAt) || app.Status.LastMessage != latest.Status.LastMessage), "operation stage rewrote app status", err)
	testkit.NoErr(t, testkit.Err(cancelOperationForTest(s, current, "user cancelled")))
	canceled := testkit.Must(s.GetOperation(op.ID))(t)
	if canceled.OperationWait != (model.OperationWait{}) {
		t.Fatalf("canceled attempt retained a wait: %+v", canceled.OperationWait)
	}
	if err := s.RecordManagedOperationStage(ctx, op, model.WaitCanonicalEdge, message); !errors.Is(err, ErrConflict) {
		t.Fatal("late stage update accepted", err)
	}
}

func TestActiveSnapshotDoesNotSurviveWorkerProgress(t *testing.T) {
	s, _, op := finalizationFixture(t)
	mustNoErr(t, s.RecordManagedOperationStage(context.Background(), op, model.WaitCanonicalEdge, "observing the route"))
	if _, err := s.FailActiveOperation(op, "stale abort"); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale administrator snapshot must be rejected, got %v", err)
	}
	wrote, err := s.OperationQueue().CancelSupersededDeploy(op, "stale cancellation")
	mustNoErr(t, err)
	if wrote {
		t.Fatal("queue canceled a deployment after its observed stage changed")
	}
	failed, err := s.FailManagedOperationGuarded(op, errors.New("worker result"))
	mustNoErr(t, err)
	if _, err := s.FailActiveOperation(failed, "late abort"); !errors.Is(err, ErrConflict) {
		t.Fatalf("even a fresh snapshot cannot overwrite a terminal result, got %v", err)
	}
	current := testkit.Must(s.GetOperation(op.ID))(t)
	if current.Status != model.OperationStatusFailed || current.ErrorMessage != "worker result" {
		t.Fatalf("expected original worker failure, got %s %q", current.Status, current.ErrorMessage)
	}
}

func TestManagedOperationFailureCodeUsesErrorIdentity(t *testing.T) {
	if got := operationFailureCode(errors.New("billing balance depleted")); got != "" {
		t.Fatalf("message alone classified as billing failure code %q", got)
	}
	wrapped := fmt.Errorf("queue deployment: %w", ErrBillingBalanceDepleted)
	if got := operationFailureCode(wrapped); got != model.OperationFailureCodeBillingBalanceDepleted {
		t.Fatalf("wrapped billing failure code = %q", got)
	}
	transient := &net.DNSError{Err: "i/o timeout", IsTimeout: true}
	if got := operationFailureCode(transient); got != model.OperationFailureCodeTransient {
		t.Fatalf("transient store error code = %q", got)
	}
}

func TestManagedFailureCodePersistsIndependentlyOfMessage(t *testing.T) {
	s, _, op := finalizationFixture(t)
	failed, err := s.FailManagedOperationGuarded(op, fmt.Errorf("resource admission is paused: %w", ErrBillingBalanceDepleted))
	mustNoErr(t, err)
	if failed.FailureCode != model.OperationFailureCodeBillingBalanceDepleted {
		t.Fatalf("failure code = %q", failed.FailureCode)
	}
	current := testkit.Must(s.GetOperation(op.ID))(t)
	if current.FailureCode != model.OperationFailureCodeBillingBalanceDepleted || current.ErrorMessage != failed.ErrorMessage {
		t.Fatalf("persisted failure differs from failure result: code=%q message=%q", current.FailureCode, current.ErrorMessage)
	}
	if _, err := s.FailManagedOperationGuarded(op, errors.New("late text-based failure")); !errors.Is(err, ErrConflict) {
		t.Fatalf("late attempt wrote after terminal failure: %v", err)
	}
}

func TestRequeueWaitUsesDurableTransitionTime(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 336618535, time.FixedZone("offset", 3600))
	stored := now.UTC().Truncate(time.Microsecond)
	deadline := stored.Add(30 * time.Second)
	for _, reason := range []model.OperationWaitReason{model.WaitImageReplication, model.WaitTrafficConfirmation, model.WaitCanonicalEdge, model.WaitCanonicalHandoff} {
		t.Run(string(reason), func(t *testing.T) {
			op := model.Operation{Status: model.OperationStatusRunning}
			requeueManagedOperationState(&op, "waiting", reason, now)
			if !op.UpdatedAt.Equal(stored) || op.RetryAt == nil || !op.RetryAt.Equal(deadline) {
				t.Errorf("updated=%v retry=%v, want %v and %v", op.UpdatedAt, op.RetryAt, stored, deadline)
			}
		})
	}
}

func TestOperationWaitSurvivesMixedControllerVersions(t *testing.T) {
	s, _, op := finalizationFixture(t)
	pending := testkit.Must(s.DeferManagedOperation(op, model.WaitImageReplication, "preparing replica"))(t)
	read := func() model.Operation { t.Helper(); return testkit.Must(s.GetOperation(op.ID))(t) }
	stored := read()
	if !stored.UpdatedAt.Equal(pending.UpdatedAt) || stored.RetryAt == nil || pending.RetryAt == nil || !stored.RetryAt.Equal(*pending.RetryAt) {
		t.Fatalf("requeue changed on round trip: updated=%v retry=%v, saved updated=%v retry=%v", pending.UpdatedAt, pending.RetryAt, stored.UpdatedAt, stored.RetryAt)
	}
	if stored.WaitReason != model.WaitImageReplication || stored.Stage != pending.Stage {
		t.Fatalf("requeue wait changed on round trip: before=%+v after=%+v", pending.OperationWait, stored.OperationWait)
	}
	// A text-only progress update cannot change a stored reason or deadline.
	_, err := s.db.Exec(`UPDATE fugue_operations SET result_message=$2,updated_at=updated_at+interval '10 seconds' WHERE id=$1`, op.ID, model.OperationResultTrafficConfirmationPending)
	mustNoErr(t, err)
	if got := read(); got.WaitReason != stored.WaitReason || got.Stage != stored.Stage || got.RetryAt == nil || !got.RetryAt.Equal(*stored.RetryAt) {
		t.Fatalf("presentation edit changed structured state: before=%+v after=%+v", stored.OperationWait, got.OperationWait)
	}
	// An older binary knows only the status and presentation columns.
	_, err = s.db.Exec(`UPDATE fugue_operations SET status='running',started_at=now(),result_message='claimed' WHERE id=$1`, op.ID)
	mustNoErr(t, err)
	if got := read(); got.OperationWait != (model.OperationWait{}) {
		t.Fatalf("old worker inherited a wait: %+v", got.OperationWait)
	}
	_, err = s.db.Exec(`UPDATE fugue_operations SET status='pending',started_at=NULL,updated_at=now(),result_message=$2 WHERE id=$1`, op.ID, model.OperationResultCanonicalHandoffPending+": draining")
	mustNoErr(t, err)
	legacy := read()
	want := model.NewOperationWait(model.WaitCanonicalHandoff, model.OperationStatusPending, legacy.UpdatedAt)
	if legacy.WaitReason != want.WaitReason || legacy.Stage != want.Stage || legacy.RetryAt == nil || want.RetryAt == nil || !legacy.RetryAt.Equal(*want.RetryAt) {
		t.Fatalf("lost legacy requeue: %+v", legacy.OperationWait)
	}
	claimed, ok, err := queuetest.Start(s.OperationQueue(), legacy)
	mustNoErr(t, err)
	if !ok || claimed.OperationWait != (model.OperationWait{}) {
		t.Fatalf("new worker inherited a wait: %+v", claimed.OperationWait)
	}
	_, err = s.DeferManagedOperation(op, model.WaitImageReplication, "late replica update")
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("stale worker could requeue a newer attempt: %v", err)
	}
	_, err = s.RequeueManagedOperationGuarded(claimed, model.OperationResultTrafficConfirmationPending)
	mustNoErr(t, err)
	if got := read(); got.OperationWait != (model.OperationWait{}) {
		t.Fatalf("new writer's text fabricated a wait: %+v", got.OperationWait)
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
	op = queuetest.MustStart(t, s.OperationQueue(), op)
	app = testkit.Must(s.GetApp(app.ID))(t)
	return s, app, op
}
func TestGuardedFinalizationCompletesAndNeverOverwritesCancellation(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "ready", true: "cancelled"}[cancel], func(t *testing.T) {
			s, app, op := finalizationFixture(t)
			if cancel {
				testkit.NoErr(t, testkit.Err(cancelOperationForTest(s, op, "user cancelled")))
			}
			_, err := s.CompleteManagedOperationGuarded(op, &app, "", "observed ready", op.DesiredSpec, nil, nil)
			testkit.Require(t, !(cancel && !errors.Is(err, ErrConflict)), "cancelled task overwritten", err)
			testkit.Require(t, !(!cancel && err != nil), err)
			current, _ := s.GetOperation(op.ID)
			testkit.Require(t, !(cancel && current.Status != model.OperationStatusCanceled), current.Status)
			if _, err = s.FailManagedOperationGuarded(op, errors.New("late failure")); !errors.Is(err, ErrConflict) {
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
	testkit.NoErr(t, testkit.Err(s.FailManagedOperationGuarded(op, errors.New("actual failure"))))
}
func TestOperationStartedAtDurablePrecision(t *testing.T) {
	a := time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC)
	b := a.Truncate(time.Microsecond).In(time.FixedZone("offset", 3600))
	testkit.Require(t, operationexecution.SameTimestamp(&a, &b), "PostgreSQL precision incorrectly fenced current worker")
	b = b.Add(time.Microsecond)
	testkit.Require(t, !operationexecution.SameTimestamp(&a, &b), "different attempt accepted")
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
	op, claimed, err := queuetest.Start(s.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), err)
	baseline, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.CompleteManagedOperationGuarded(op, &baseline, "", "runtime verified", &next, nil, nil)))
	persisted, err := s.GetApp(app.ID)
	testkit.Requiref(t, !(err != nil || persisted.Spec.Image != next.Image || persisted.Spec.Env["CONFIG"] != "retain"), "bad completion: %v %+v", err, persisted.Spec)
	if _, err = s.FailManagedOperationGuarded(op, errors.New("late failure")); !errors.Is(err, ErrConflict) {
		t.Fatal("completed task overwritten", err)
	}
	next.Image = "registry.example/service:another"
	op, err = s.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &next})
	mustNoErr(t, err)
	op, claimed, err = queuetest.Start(s.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !claimed), err)
	baseline, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_apps SET spec_json=jsonb_set(spec_json,'{env,CONFIG}','"changed"') WHERE id=$1`, app.ID)))
	if _, err = s.CompleteManagedOperationGuarded(op, &baseline, "", "stale observation", &next, nil, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("configuration fence failed", err)
	}
	testkit.NoErr(t, testkit.Err(cancelOperationForTest(s, op, "user cancelled")))
	if _, err = s.FailManagedOperationGuarded(op, errors.New("late failure")); !errors.Is(err, ErrConflict) {
		t.Fatal("cancellation overwritten", err)
	}
}
