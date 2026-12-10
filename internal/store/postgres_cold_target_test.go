package store

import (
	"fugue/internal/model"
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
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op.ID, hash, next)), ErrConflict, "pending operation committed")
	op, claimed, err := f.store.TryClaimPendingOperation(op.ID)
	testkit.Requiref(t, !(err != nil || !claimed), "claim: %v", err)
	testkit.ErrIs(t, testkit.Err(f.store.UpdateBackingServiceSpec(f.service.ID, f.service.Spec)), ErrConflict, "concurrent change permitted")
	wrong := next
	wrong.Password = "different"
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op.ID, hash, wrong)), ErrConflict, "credential changed")
	wrong = next
	wrong.EndpointServiceName = "another-host"
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op.ID, hash, wrong)), ErrConflict, "stable endpoint changed")
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op.ID, "stale", next)), ErrConflict, "stale configuration committed")
	for i := 0; i < 2; i++ {
		if _, err := f.store.CommitColdPostgresTarget(op.ID, hash, next); err != nil {
			t.Fatalf("commit/retry %d: %v", i, err)
		}
	}
	app := testkit.Must(f.store.GetApp(f.app.ID))(t)
	testkit.Require(t, !(app.Spec.RuntimeID != f.app.Spec.RuntimeID || app.Spec.Replicas != f.app.Spec.Replicas), "database commit overwrote application placement")
	testkit.NoErr(t, testkit.Err(f.store.CompleteManagedOperationWithResult(op.ID, "", "verified", &app.Spec, nil)))
	service := testkit.Must(f.store.GetBackingService(f.service.ID))(t)
	testkit.Require(t, !(service.Spec.Postgres.ServiceName != next.ServiceName || service.Spec.Postgres.EndpointServiceName != current.ServiceName), "completion reverted target")
	testkit.ErrIs(t, testkit.Err(f.store.CommitColdPostgresTarget(op.ID, hash, next)), ErrConflict, "completed lease reused")
}
