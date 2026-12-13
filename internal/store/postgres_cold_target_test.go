package store

import (
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/storagerecovery"
	"fugue/internal/testkit"
	"testing"
)

func TestColdTargetCommitLeaseCASAndStableEndpoint(t *testing.T) {
	f := newManagedPostgresPlacementFixture(t, true)
	current := *model.CloneAppPostgresSpec(f.service.Spec.Postgres)
	next := current
	next.RuntimeID = f.targetRuntime.ID
	next.ServiceName = "restored-cluster"
	next.EndpointServiceName = current.ServiceName
	next.StorageClassName = "cloneable"
	next.StorageSize = "4Gi"
	desired := f.app.Spec
	requested := current
	requested.RuntimeID = next.RuntimeID
	requested.StorageClassName = next.StorageClassName
	requested.StorageSize = next.StorageSize
	desired.Postgres = &requested
	op, err := f.store.CreateOperation(model.Operation{TenantID: f.tenant.ID, AppID: f.app.ID, ServiceID: f.service.ID, Type: storagerecovery.OperationType, TargetRuntimeID: f.targetRuntime.ID, DesiredSpec: &desired})
	mustNoErr(t, err)
	hash := PostgresSpecFingerprint(current)
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op, hash, next)), ErrConflict, "pending operation committed")
	op = queuetest.MustStart(t, f.store.OperationQueue(), op)
	old := op
	if _, err := f.store.RequeueManagedOperationGuarded(old, "interrupted"); err != nil {
		t.Fatal(err)
	}
	op = queuetest.MustStart(t, f.store.OperationQueue(), op)
	if _, err := f.store.CommitColdPostgresTarget(old, hash, next); err != ErrConflict {
		t.Fatalf("stale cold commit returned %v", err)
	}
	if _, err := f.store.UpdateBoundPostgresForOperation(old, f.service, current); err != ErrConflict {
		t.Fatalf("stale recovery update returned %v", err)
	}
	changed := op
	altered := *op.DesiredSpec
	altered.Postgres = model.CloneAppPostgresSpec(altered.Postgres)
	altered.Postgres.StorageSize = "8Gi"
	changed.DesiredSpec = &altered
	if _, err := f.store.CommitColdPostgresTarget(changed, hash, next); err != ErrConflict {
		t.Fatalf("rewritten intent returned %v", err)
	}
	testkit.ErrIs(t, testkit.Err(f.store.UpdateBackingServiceSpec(f.service.ID, f.service.Spec)), ErrConflict, "concurrent change permitted")
	wrong := next
	wrong.Password = "different"
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op, hash, wrong)), ErrConflict, "credential changed")
	wrong = next
	wrong.EndpointServiceName = "another-host"
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op, hash, wrong)), ErrConflict, "stable endpoint changed")
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op, "stale", next)), ErrConflict, "stale configuration committed")
	for i := 0; i < 2; i++ {
		if _, err := f.store.CommitColdPostgresTarget(op, hash, next); err != nil {
			t.Fatalf("commit/retry %d: %v", i, err)
		}
	}
	app := testkit.Must(f.store.GetApp(f.app.ID))(t)
	testkit.Require(t, !(app.Spec.RuntimeID != f.app.Spec.RuntimeID || app.Spec.Replicas != f.app.Spec.Replicas), "database commit overwrote application placement")
	testkit.NoErr(t, testkit.Err(f.store.CompleteManagedOperationGuarded(op, nil, "", "verified", &app.Spec, nil, nil)))
	service := testkit.Must(f.store.GetBackingService(f.service.ID))(t)
	testkit.Require(t, !(service.Spec.Postgres.ServiceName != next.ServiceName || service.Spec.Postgres.EndpointServiceName != current.ServiceName), "completion reverted target")
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op, hash, next)), ErrConflict, "completed lease reused")
}

func TestBoundLocalizationRejectsReclaimedAttemptAndStaleService(t *testing.T) {
	f := newManagedPostgresPlacementFixture(t, true)
	next := *model.CloneAppPostgresSpec(f.service.Spec.Postgres)
	next.StorageSize = "4Gi"
	desired := f.app.Spec
	desired.Postgres = &next
	op, err := f.store.CreateOperation(model.Operation{TenantID: f.tenant.ID, AppID: f.app.ID, ServiceID: f.service.ID, Type: model.OperationTypeDatabaseLocalize, TargetRuntimeID: next.RuntimeID, DesiredSpec: &desired})
	if err != nil {
		t.Fatal(err)
	}
	old := queuetest.MustStart(t, f.store.OperationQueue(), op)
	if _, err := f.store.RequeueManagedOperationGuarded(old, "interrupted"); err != nil {
		t.Fatal(err)
	}
	op = queuetest.MustStart(t, f.store.OperationQueue(), op)
	if _, err := f.store.UpdateBoundPostgresForOperation(old, f.service, next); err != ErrConflict {
		t.Fatalf("stale attempt wrote bound service: %v", err)
	}
	target, err := f.store.UpdateBoundPostgresForOperation(op, f.service, next)
	if err != nil {
		t.Fatal(err)
	}
	if target.Spec.Postgres.StorageSize != next.StorageSize {
		t.Fatal("lost the authorized storage size")
	}
	if _, err := f.store.UpdateBoundPostgresForOperation(op, f.service, *f.service.Spec.Postgres); err != ErrConflict {
		t.Fatalf("stale service snapshot overwrote a newer step: %v", err)
	}
}
