package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func stopStorageOwner(t *testing.T, s *Store, a model.App) model.App {
	t.Helper()
	zero := 0
	stop := testkit.Must(s.CreateOperation(model.Operation{TenantID: a.TenantID, AppID: a.ID, Type: model.OperationTypeScale, DesiredReplicas: &zero}))(t)
	stop = queuetest.MustStart(t, s.OperationQueue(), stop)
	_ = testkit.Must(s.CompleteManagedOperationGuarded(stop, nil, "", "stopped", nil, nil, nil))(t)
	return testkit.Must(s.GetApp(a.ID))(t)
}

func TestNodeStorageStopReclaimReplaceAndRelease(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	x := nodeFixture(t, s, "local")
	x.policy(t, "default", 4*storageGiB-4096)
	tenant := nodeTenant(t, s, "owner", 60)
	a := testkit.Must(tenant.create("data", "50Gi", ""))(t)
	source := x.materialize(t, a, "volume-one")
	a = stopStorageOwner(t, s, a)
	x.report(t)
	reduced := nodeActive(t, s, a)
	if !reduced.PendingDecrease() || reduced.Authorized() != source.Authorized() {
		t.Fatal("decrease must keep previous exposure", reduced)
	}
	x.execute(t, reduced, 4096, true)
	if n := nodeActive(t, s, a); n.Authorized() != source.Authorized() {
		t.Fatal("task completion alone refunded authorization")
	}
	x.report(t)
	source = nodeActive(t, s, a)
	if source.PendingDecrease() || source.Authorized() != (32<<20)+4096 {
		t.Fatal("incorrect confirmed reclaim", source)
	}
	req := sc.Request{Reservation: "50Gi", AllowDowntime: true, AllowReplacement: true}
	preview := testkit.Must(s.StorageCapacity(ctx, a, req))(t)
	if preview.Plan == nil || !preview.Plan.Executable || preview.Plan.Projection == nil || preview.Plan.Projection.After != 50*storageGiB || preview.Plan.Projection.Peak != 50*storageGiB+source.Authorized() {
		t.Fatalf("wrong steady or peak projection %+v", preview.Plan)
	}
	req.Revision = &preview.Revision
	req.Digest = preview.Plan.Digest
	submit := func() (model.Operation, error) {
		return s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: a.ID, TenantID: a.TenantID}, req, preview.SpecHash, "app-action:"+a.ID, "reviewed", "hash")
	}
	op := testkit.Must(submit())(t)
	if duplicate := testkit.Must(submit())(t); duplicate.ID != op.ID {
		t.Fatal("duplicate reservation")
	}
	op = queuetest.MustStart(t, s.OperationQueue(), op)
	a = testkit.Must(s.GetApp(a.ID))(t)
	appPool := testkit.Must(s.AppStoragePool(ctx, a))(t)
	var target sc.Binding
	for _, b := range appPool.Bindings {
		if b.State == "preparing" {
			target = b
		}
	}
	if target.ID != source.ID || target.Generation != 2 || target.Class() != sc.NodeFullClass || appPool.Holds != 50*storageGiB || target.Placement.Pool != "" {
		t.Fatal("wrong thick target or domain hold", target, appPool.Holds)
	}
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, "volume-two", ""))(t)
	x.part.Snapshot.VGFree -= 50 * storageGiB
	x.part.Snapshot.Volumes = append(x.part.Snapshot.Volumes, sc.Volume{PVC: target.PVC, Backend: "independent-lv", Limit: 50 * storageGiB, Allocated: 50 * storageGiB, Kind: sc.Thick})
	x.report(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, target.PVC, "second-pv"))(t)
	_ = testkit.Must(s.CompleteStorageCapacity(op, a, StorageCutover{Source: source, Target: target, CopySHA256: strings.Repeat("ac", 32)}))(t)
	a = testkit.Must(s.GetApp(a.ID))(t)
	if b := nodeActive(t, s, a); b.Generation != 2 || b.Authorized() != 50*storageGiB {
		t.Fatal("cutover did not commit target")
	}
	r := ReleaseNodeVolume{Tenant: a.TenantID, Domain: x.pool.Domain, Epoch: x.pool.Device.Epoch, Cleanup: storageFixtureTime(t, s), Confirmation: StorageReleaseConfirmation{
		ID: source.ID, Generation: source.Generation, Claim: source.Claim, PVC: source.PVC, PV: source.PV, Backend: source.Backend, Project: source.Project, Verified: true, Evidence: "separate backend cleanup"}}
	future := r
	future.Cleanup = future.Cleanup.Add(time.Minute)
	if _, err := s.ReleaseStorageGeneration(ctx, future); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("future cleanup should be rejected before settlement: %v", err)
	}
	early := r
	early.Cleanup = early.Cleanup.Add(-time.Hour)
	if _, err := s.ReleaseStorageGeneration(ctx, early); !errors.Is(err, ErrConflict) {
		t.Fatalf("pre-retention receipt should conflict: %v", err)
	}
	if _, err := s.ReleaseStorageGeneration(ctx, r); err == nil || errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected a valid cleanup blocked by a present source: %v", err)
	}
	x.part.Snapshot.Volumes = x.part.Snapshot.Volumes[1:]
	delete(x.part.Revisions, source.PVC)
	x.report(t)
	if _, err := s.ReleaseStorageGeneration(ctx, r); err == nil {
		t.Fatal("a missing directory does not settle a quota")
	}
	x.part.Cleared = []int64{source.Project}
	x.report(t)
	for range 2 {
		got := testkit.Must(s.ReleaseStorageGeneration(ctx, r))(t)
		if got.Binding.State != "released" {
			t.Fatal(got)
		}
	}
	ledger := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t)
	if ledger.Budget.Authorized != 50*storageGiB || len(ledger.Bindings) != 1 {
		t.Fatalf("retained amount not released exactly once %+v", ledger)
	}
	x.transition(t, "draining")
	view := testkit.Must(s.StorageCapacity(ctx, a, sc.Request{}))(t)
	if view.Effective.State != "verified" || *view.Effective.Reserved != 50*storageGiB {
		t.Fatal("drain invalidated reservation")
	}
	if _, err := tenant.create("no-fallback", "1Gi", ""); err == nil {
		t.Fatal("new default fell through to a legacy volume")
	}
}

func TestNodeStorageInventoryPublicationAndConflicts(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	x := nodeFixture(t, s, "snapshot")
	other := nodeFixture(t, s, "other")
	part := x.part
	part.Sequence++
	part.Snapshot.At = storageFixtureTime(t, s)
	part.Parts = 2
	part.Index = 1
	part.Digest = part.Checksum()
	if _, err := s.ReportStorageInventory(ctx, other.id, part); err == nil {
		t.Fatal("another node published the inventory")
	}
	for range 2 {
		r := testkit.Must(s.ReportStorageInventory(ctx, x.id, part))(t)
		if len(r.Missing) != 1 || r.Missing[0] != 0 || r.Published != x.part.Sequence {
			t.Fatal("partial inventory changed evidence", r)
		}
	}
	part.Index = 0
	part.Digest = part.Checksum()
	for range 2 {
		r := testkit.Must(s.ReportStorageInventory(ctx, x.id, part))(t)
		if r.Published != part.Sequence || len(r.Missing) > 0 {
			t.Fatal("complete inventory not published once", r)
		}
	}
	if _, err := s.ReportStorageInventory(ctx, x.id, x.part); err == nil {
		t.Fatal("accepted stale inventory")
	}
	part.Snapshot.Free--
	part.Digest = part.Checksum()
	if _, err := s.ReportStorageInventory(ctx, x.id, part); err == nil {
		t.Fatal("conflicting replay accepted")
	}
	p := testkit.Must(s.StorageNodePool(ctx, x.pool.ID))(t)
	if p.State != "quarantined" || p.Snapshot.Free != x.part.Snapshot.Free {
		t.Fatal("conflict did not isolate domain")
	}
	if _, err := s.StorageNodePool(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatal("unexpected discovery")
	}
	page := testkit.Must(s.ListStorageNodePools(ctx, PoolFilter{Limit: 1}))(t)
	if len(page.Items) != 1 || page.Next == "" {
		t.Fatal(page)
	}
	tail := testkit.Must(s.ListStorageNodePools(ctx, PoolFilter{Limit: 1, Cursor: page.Next}))(t)
	if len(tail.Items) != 1 || tail.Items[0].ID == page.Items[0].ID || tail.Next != "" {
		t.Fatal(tail)
	}
}

func TestNodeStorageIntentAndPinnedClass(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	x := nodeFixture(t, s, "intent")
	x.policy(t, "default", 8*storageGiB)
	owner := nodeTenant(t, s, "new-owner", 20)
	spec := model.AppSpec{RuntimeID: owner.policy.Runtime, Image: "registry.example/test:1", Replicas: 0, PersistentStorage: &model.AppPersistentStorageSpec{
		StorageSize: "9Gi", StorageReservation: "9Gi", Mode: model.AppPersistentStorageModeDedicatedPVC,
		Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	a := testkit.Must(s.CreateApp(owner.policy.Tenant, owner.project.ID, "cold", "", spec))(t)
	b := nodeActive(t, s, a)
	if b.Authorized() != 0 || b.Placement.Domain != "" || b.Class() != sc.NodeFullClass {
		t.Fatal("cold intent allocated storage", b)
	}
	ledger := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t)
	if ledger.Budget.Authorized != 0 {
		t.Fatal("cold intent charged")
	}
	spec.Replicas = 1
	spec.PersistentStorage.StorageReservation = ""
	spec.PersistentStorage.StorageClassName = model.AppStorageClassFugueLocalRWO
	legacy := testkit.Must(s.CreateApp(owner.policy.Tenant, owner.project.ID, "pinned", "", spec))(t)
	if legacy.Spec.PersistentStorage.StorageReservation != "" || legacy.Spec.PersistentStorage.StorageClassName != model.AppStorageClassFugueLocalRWO {
		t.Fatal("pinned legacy storage was reclassified")
	}
}
