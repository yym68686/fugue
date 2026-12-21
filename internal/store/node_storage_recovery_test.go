package store

import (
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
	"testing"
)

func TestNodeStorageObservationAndFailedGrantRecovery(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	x := nodeFixture(t, s, "observer")
	owner := nodeTenant(t, s, "observer-owner", 20)
	spec := model.AppSpec{Image: "registry.example/test:1", RuntimeID: owner.policy.Runtime, Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{StorageClassName: model.AppStorageClassFugueLocalRWO, DefaultedClass: true,
			StorageSize: "10Gi", Mode: model.AppPersistentStorageModeMovableRWO, Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	baseline := nodeTenant(t, s, "baseline", 20)
	baseApp := testkit.Must(s.CreateApp(baseline.policy.Tenant, baseline.project.ID, "baseline", "", spec.DeepCopy()))(t)
	base := testkit.Must(s.TenantStorageCapacity(ctx, baseApp.TenantID))(t)
	before := testkit.Must(s.GetTenantBillingSummary(baseApp.TenantID))(t)
	x.policy(t, "observe", storageGiB)
	old := testkit.Must(s.CreateApp(owner.policy.Tenant, owner.project.ID, "shadow", "", spec.DeepCopy()))(t)
	if ps := old.Spec.PersistentStorage; ps.StorageReservation != "" || sc.NodeClass(ps.StorageClassName) || ps.ClaimName != "" {
		t.Fatal("observation mutated the spec")
	}
	view := testkit.Must(s.TenantStorageCapacity(ctx, old.TenantID))(t)
	after := testkit.Must(s.GetTenantBillingSummary(old.TenantID))(t)
	if len(view.Bindings) != 0 || base.Budget.Authorized != view.Budget.Authorized ||
		base.Budget.Available != view.Budget.Available || before.HourlyRateMicroCents != after.HourlyRateMicroCents ||
		before.ManagedCommitted != after.ManagedCommitted || baseApp.Status.CurrentReplicas != old.Status.CurrentReplicas {
		t.Fatalf("observation changed commitment, before=%+v after=%+v", base, view)
	}
	t.Logf("legacy and observed storage before first deploy: %d bytes / %d bytes", base.Budget.Authorized, view.Budget.Authorized)
	x.policy(t, "default", storageGiB)
	a := testkit.Must(owner.create("first", "10Gi", ""))(t)
	b := x.claim(t, a, "data")
	tasks := testkit.Must(s.PendingStorageGrants(ctx, x.id, 1))(t)
	if len(tasks) != 1 {
		t.Fatal(tasks)
	}
	cmd := testkit.Must(s.UpdateStorageGrantTask(ctx, x.id, tasks[0].ID, model.NodeUpdateTaskStatusRunning))(t)
	_ = testkit.Must(s.UpdateStorageGrantTask(ctx, x.id, cmd.ID, model.NodeUpdateTaskStatusFailed))(t)
	x.report(t)
	if len(testkit.Must(s.PendingStorageGrants(ctx, x.id, 1))(t)) != 0 || nodeActive(t, s, a).Authorized() != b.Authorized() {
		t.Fatal("failed grant retried or refunded without verification")
	}
	x.transition(t, "quarantined")
	x.transition(t, "verifying")
	// Simulate a failure recorded after the operator began this check.
	// A later inventory alone cannot authorize a retry of that failure.
	_, err := s.db.ExecContext(ctx, `UPDATE fugue_storage_bindings SET grant_completed_at=clock_timestamp()
 WHERE grant_task_id=$1 AND grant_error IS NOT NULL`, cmd.ID)
	mustNoErr(t, err)
	x.report(t)
	x.transition(t, "ready")
	if len(testkit.Must(s.PendingStorageGrants(ctx, x.id, 1))(t)) != 0 {
		t.Fatal("a failure newer than the review was rearmed")
	}
	x.transition(t, "draining")
	x.transition(t, "verifying")
	x.report(t)
	x.transition(t, "ready")
	retry := testkit.Must(s.PendingStorageGrants(ctx, x.id, 1))(t)
	if len(retry) != 1 || retry[0].ID != cmd.ID {
		t.Fatal("changed task while recovering")
	}
	x.execute(t, b, 4096, true)
	x.report(t)
	if got := nodeActive(t, s, a); got.Placement.Confirmed != b.Placement.Target || got.Placement.Revision != b.Placement.Revision {
		t.Fatal("stale grant after recovery")
	}
}

func TestNodeStorageUnknownInventoryIsLocal(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	x, y := nodeFixture(t, s, "foreign"), nodeFixture(t, s, "healthy")
	part := x.part
	part.Sequence++
	part.Snapshot.At = storageFixtureTime(t, s)
	part.Count = 1
	part.Snapshot.Volumes = []sc.Volume{{Kind: sc.Thick, PVC: "orphan", Backend: "foreign-backend", Limit: storageGiB, Allocated: storageGiB}}
	part.Digest = part.Checksum()
	if _, err := s.ReportStorageInventory(ctx, x.id, part); err == nil {
		t.Fatal("accepted foreign LV")
	}
	p := testkit.Must(s.StorageNodePool(ctx, x.pool.ID))(t)
	if p.State != "quarantined" || p.Sequence != x.pool.Sequence || testkit.Must(s.StorageNodePool(ctx, y.pool.ID))(t).State != "ready" {
		t.Fatal("unknown object was published or isolated wrong domain")
	}
}
