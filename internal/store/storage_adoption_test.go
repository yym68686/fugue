package store

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func stoppedLegacy(t *testing.T, f *capacityFixture, n *storageNodeFixture, name string) (model.App, sc.LegacySource) {
	t.Helper()
	ps := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageSize: "1Gi", StorageClassName: "old-rwo", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}
	a := testkit.Must(f.s.CreateApp(f.policy.Tenant, f.project.ID, name, "", model.AppSpec{Image: "registry.example/test:1", RuntimeID: f.policy.Runtime, Replicas: 1, PersistentStorage: ps}))(t)
	return stopLegacy(t, f, n, a)
}

func stopLegacy(t *testing.T, f *capacityFixture, n *storageNodeFixture, a model.App) (model.App, sc.LegacySource) {
	t.Helper()
	name, ps := a.Name, a.Spec.PersistentStorage
	zero := 0
	stop := testkit.Must(f.s.CreateOperation(model.Operation{TenantID: a.TenantID, AppID: a.ID, Type: model.OperationTypeScale, DesiredReplicas: &zero}))(t)
	stop = queuetest.MustStart(t, f.s.OperationQueue(), stop)
	testkit.Must(f.s.CompleteManagedOperationGuarded(stop, nil, "", "stopped", nil, nil, nil))(t)
	a = testkit.Must(f.s.GetApp(a.ID))(t)
	src := sc.LegacySource{Namespace: runtime.NamespaceForTenant(a.TenantID), Claim: runtime.PersistentStoragePVCName(a, *a.Spec.PersistentStorage), PVC: "source-" + name, PVName: "pv-" + name, PV: "legacy-" + name, Class: ps.StorageClassName, Driver: "local.csi.openebs.io", Handle: "handle-" + name, Filesystem: "ext4", Node: n.pool.Device.Node, UID: n.pool.Device.NodeUID, Reclaim: "Retain", Limit: storageGiB, Pods: &zero, Attachments: &zero}
	return a, src
}
func reviewedAdoption(v sc.AdoptionPlan) sc.Adoption {
	return sc.Adoption{Source: v.Source, Approval: sc.AdoptionConfirmation{Pool: v.Pool, Digest: v.Digest, Peak: v.Peak, Downtime: true, Retain: true, Recovery: "restored-snapshot", Isolation: "writer-fence", Cost: "cost-review", End: time.Now().Add(time.Hour)}}
}

func TestLegacyAdoptionCutover(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	f := nodeTenant(t, s, "one", 4)
	n := nodeFixture(t, s, "host")
	n.policy(t, "default", 256<<20)
	a, src := stoppedLegacy(t, f, n, "source")
	other, sourceB := stoppedLegacy(t, f, n, "next")
	if _, err := s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: a.ID, TenantID: a.TenantID}, sc.Request{Reservation: "0"}, model.AppSpecSHA256(a.Spec), "capacity", "ordinary", "h"); err == nil {
		t.Fatal("ordinary action adopted a legacy PVC")
	}
	preview := func(app model.App, source sc.LegacySource) sc.AdoptionPlan {
		return testkit.Must(s.PreviewStorageAdoption(ctx, app, source, n.pool.ID, 16<<20))(t)
	}
	v := preview(a, src)
	if !v.Executable || v.Grant <= v.Peak || v.Digest == "" {
		t.Fatalf("bad plan %+v", v)
	}
	if after := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t); len(after.Bindings) != 0 || after.Budget.Authorized != 0 {
		t.Fatalf("preview changed budget %+v", after)
	}
	review := reviewedAdoption(v)
	submit := func(key, hash string) (model.Operation, error) {
		return s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: a.ID, TenantID: a.TenantID}, sc.Request{Adoption: &review}, v.Hash, "storage-adoption:"+a.ID, key, hash)
	}
	review.Source.PVC = "another"
	if _, err := submit("changed", "h"); err == nil {
		t.Fatal("changed PVC accepted")
	}
	review = reviewedAdoption(v)
	op := testkit.Must(submit("copy", "first"))(t)
	if replay := testkit.Must(submit("copy", "first"))(t); replay.ID != op.ID {
		t.Fatal("copy replay created another operation")
	}
	if _, err := submit("copy", "different"); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("unexpected replay: %v", err)
	}
	if _, err := s.CreateOperation(model.Operation{Type: model.OperationTypeDelete, AppID: a.ID, TenantID: a.TenantID}); err == nil {
		t.Fatal("concurrent delete admitted")
	}
	if preview(other, sourceB).Executable {
		t.Fatal("two copies share the same peak budget")
	}
	if after := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t); after.Budget.Authorized != storageGiB+v.Grant {
		t.Fatalf("overlap budget %+v", after)
	}
	op = queuetest.MustStart(t, s.OperationQueue(), op)
	base := testkit.Must(s.GetApp(a.ID))(t)
	next := base
	next.Spec = op.DesiredSpec.DeepCopy()
	target := testkit.Must(s.AppStoragePool(ctx, next))(t).Bindings[0]
	if target.Placement.Source != "adoption" || target.Claim == src.Claim || target.Reserved != 0 || target.Limit != src.Limit {
		t.Fatalf("target %+v", target)
	}
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, "", ""))(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, "new-source", ""))(t)
	if tasks := testkit.Must(s.PendingStorageGrants(ctx, n.id, 10))(t); len(tasks) != 0 {
		t.Fatal("grant issued before PV identity")
	}
	if _, err := s.RecordStorageClaim(ctx, a.TenantID, target, "new-source", "new-pv"); err == nil {
		t.Fatal("PV activated before kernel readback")
	}
	n.execute(t, target, 4096, true)
	n.report(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, "new-source", "new-pv"))(t)
	proof := StorageCutover{Legacy: &src, Target: target}
	if _, err := s.CompleteStorageCapacity(op, base, proof); err == nil {
		t.Fatal("cutover without copy digest")
	}
	proof.CopySHA256 = strings.Repeat("a1", 32)
	if _, err := s.CompleteStorageCapacity(op, base, proof); err == nil {
		t.Fatal("unrecorded digest accepted")
	}
	receipt := sc.CopyReceipt{PodUID: "copy-helper", PVC: target.PVC, PV: target.PV, Finished: storageFixtureTime(t, s), Digest: proof.CopySHA256}
	mustNoErr(t, s.RecordAdoptionCopy(ctx, op, receipt))
	mustNoErr(t, s.RecordAdoptionCopy(ctx, op, receipt))
	recovered := testkit.Must(s.StorageAdoption(ctx, a, op.ID))(t)
	if recovered.Copy == nil || *recovered.Copy != receipt {
		t.Fatalf("missing copy receipt %+v", recovered.Copy)
	}
	receipt.PodUID = "other-helper"
	if err := s.RecordAdoptionCopy(ctx, op, receipt); err == nil {
		t.Fatal("overwrote the first copy receipt")
	}
	if _, err := s.CompleteStorageCapacity(op, base, proof); err == nil {
		t.Fatal("cutover before a later device observation")
	}
	n.report(t)
	wrong := src
	wrong.PV = "other"
	proof.Legacy = &wrong
	if _, err := s.CompleteStorageCapacity(op, base, proof); err == nil {
		t.Fatal("cutover with replaced PV")
	}
	proof.Legacy = &src
	testkit.Must(s.CompleteStorageCapacity(op, base, proof))(t)
	updated := testkit.Must(s.GetApp(a.ID))(t)
	if updated.Spec.Replicas != 0 || updated.Spec.PersistentStorage.ClaimName != target.Claim || updated.Spec.PersistentStorage.StorageSize != "1Gi" || nodeActive(t, s, updated).PVC != "new-source" {
		t.Fatal("changed desired state or lost new identity")
	}
	protected := testkit.Must(s.ProtectedStorageClaims(ctx, a.TenantID, a.ID))(t)
	if protected[src.Claim] != src.PVC || protected[target.Claim] != target.PVC {
		t.Fatalf("lost retained source %+v", protected)
	}
	if after := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t); after.Budget.Authorized != storageGiB+v.Grant {
		t.Fatalf("early refund %+v", after)
	}
	if replay := testkit.Must(submit("copy", "first"))(t); replay.ID != op.ID {
		t.Fatal("post-cutover replay changed identity")
	}
	if preview(other, sourceB).Executable {
		t.Fatal("another migration started before business acceptance and source settlement")
	}
	settlement := AdoptionSettlement{Stage: "baseline", Digest: v.Digest, PVC: src.PVC, PV: src.PV, Evidence: "validated-business-and-recovery", Expected: storageGiB}
	_, err := s.db.Exec(`INSERT INTO fugue_localpv_inventories(id,node_id,cluster_node_name,vg_name,pv_size_bytes,pv_free_bytes,lv_count,lv_names_json,reported_by_node_updater_id,observed_at,created_at,updated_at)
 VALUES('sample','worker',$1,'source-vg',$2,$3,1,jsonb_build_array($4::text),$5,clock_timestamp(),now(),now())`, src.Node, 100*storageGiB, 20*storageGiB, src.Handle, n.id)
	mustNoErr(t, err)
	settle := func() (AdoptionReceipt, error) { return s.SettleStorageAdoption(ctx, op.ID, settlement, src) }
	_, err = s.db.Exec(`UPDATE fugue_localpv_inventories SET lv_count=2 WHERE id='sample'`)
	mustNoErr(t, err)
	if _, err = settle(); err == nil {
		t.Fatal("accepted a partial LV list")
	}
	_, err = s.db.Exec(`UPDATE fugue_localpv_inventories SET lv_count=1, reported_by_node_updater_id='other' WHERE id='sample'`)
	mustNoErr(t, err)
	if _, err = settle(); err == nil {
		t.Fatal("accepted an unrelated inventory reporter")
	}
	_, err = s.db.Exec(`UPDATE fugue_localpv_inventories SET reported_by_node_updater_id=$1, observed_at=clock_timestamp()+interval '1 minute' WHERE id='sample'`, n.id)
	mustNoErr(t, err)
	if _, err = settle(); err == nil {
		t.Fatal("accepted a future report inside the general inventory skew allowance")
	}
	_, err = s.db.Exec(`UPDATE fugue_localpv_inventories SET observed_at=(SELECT retained_at FROM fugue_storage_adoptions WHERE operation_id=$1) WHERE id='sample'`, op.ID)
	mustNoErr(t, err)
	if _, err = settle(); err == nil {
		t.Fatal("accepted a sample that did not follow retention")
	}
	_, err = s.db.Exec(`UPDATE fugue_localpv_inventories SET observed_at=clock_timestamp() WHERE id='sample'`)
	mustNoErr(t, err)
	if got := testkit.Must(settle())(t); got.Count != 0 || got.State != "retained" {
		t.Fatal(got)
	}
	settlement.Stage = "observe"
	settlement.Evidence = "verified-original-driver-release"
	if _, err = settle(); err == nil {
		t.Fatal("released an existing LV")
	}
	refresh := func(delta int64) {
		_, err := s.db.Exec(`UPDATE fugue_localpv_inventories SET lv_count=0,lv_names_json='[]',observed_at=clock_timestamp(),pv_free_bytes=$1 WHERE id='sample'`, 20*storageGiB+delta)
		mustNoErr(t, err)
	}
	refresh(storageGiB - 4096)
	if _, err = settle(); err == nil {
		t.Fatal("rounded a shortfall up")
	}
	settlement.OtherAllocated = 4096
	if got := testkit.Must(settle())(t); got.Count != 1 || got.Returned != 0 {
		t.Fatal(got)
	}
	settlement.Confirm = true
	if _, err = settle(); err == nil {
		t.Fatal("counted a repeated observation twice")
	}
	refresh(storageGiB - 4096)
	got := testkit.Must(settle())(t)
	if got.Count != 2 || got.State != "released" || got.Returned != storageGiB {
		t.Fatal(got)
	}
	if replay := testkit.Must(settle())(t); replay.Count != 2 {
		t.Fatal(replay)
	}
	if after := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t); after.Budget.Authorized != v.Grant {
		t.Fatal("source budget was not released exactly once")
	}
	if next := preview(other, sourceB); !next.Executable {
		t.Fatalf("domain remained blocked after verified reclamation %+v", next.Blockers)
	}
	if claims := testkit.Must(s.ProtectedStorageClaims(ctx, a.TenantID, a.ID))(t); len(claims) != 1 || claims[target.Claim] != target.PVC {
		t.Fatalf("lost target %+v", claims)
	}
}

func TestLegacyAdoptionFailsClosed(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	f := nodeTenant(t, s, "limited", 1)
	n := nodeFixture(t, s, "worker")
	n.policy(t, "explicit", 256<<20)
	a, src := stoppedLegacy(t, f, n, "volume")
	preview := func(id string) sc.AdoptionPlan {
		return testkit.Must(s.PreviewStorageAdoption(t.Context(), a, src, id, 0))(t)
	}
	if p := preview(""); p.Executable || len(p.Blockers) == 0 {
		t.Fatal("unselected target admitted")
	}
	if p := preview(n.pool.ID); p.Executable || len(p.Blockers) == 0 {
		t.Fatal("old authorization was spent again")
	}
	src.Reclaim = "Delete"
	if p := preview(n.pool.ID); p.Executable || p.Digest != "" {
		t.Fatal("unprotected source admitted")
	}
}

func sharedAdoptionFixture(t *testing.T, s *Store, budget int64) (*storageNodeFixture, sc.RuntimePolicy) {
	t.Helper()
	n := unreportedRoot(t, s, "shared-host")
	d := &n.part.Device
	d.Root.Sharing = &sc.RootSharing{MaxVolumes: 6, VolumeLimit: 10 * storageGiB}
	d.Root.Budget = budget
	d.Capabilities = append(d.Capabilities, sc.RootShared)
	slices.Sort(d.Capabilities)
	_, err := s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json=capabilities_json||'["root_shared_v2"]'::jsonb WHERE id=$1`, n.id)
	mustNoErr(t, err)
	n.enroll(t)
	policy := sc.Disabled(d.Runtime)
	policy.Stage, policy.Contract, policy.Percent = "default", "shared_ceiling", 100
	policy.RootNodeUID, policy.Capabilities = d.NodeUID, []string{sc.RootProject, sc.RootShared}
	policy.AllowLegacyAdoption = true
	return n, policy
}

func approveAdoptionPolicy(t *testing.T, s *Store, policy sc.RuntimePolicy) sc.RuntimePolicy {
	t.Helper()
	update := sc.PolicyUpdate{Policy: policy, Preview: true}
	v := testkit.Must(s.ReviewStoragePolicy(t.Context(), policy.Runtime, &update))(t)
	update.Preview, update.Digest = false, v.Digest
	return testkit.Must(s.ReviewStoragePolicy(t.Context(), policy.Runtime, &update))(t).Current
}

func TestSharedRootDedicatedAdoption(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	f := nodeTenant(t, s, "workspace", 20)
	ps := &model.AppPersistentStorageSpec{StorageSize: "1Gi", StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Path: "/data"}}}
	a := testkit.Must(s.CreateApp(f.policy.Tenant, f.project.ID, "test-service", "", model.AppSpec{Image: "registry.example/test:v1", RuntimeID: f.policy.Runtime, Replicas: 1, PersistentStorage: ps}))(t)
	n, policy := sharedAdoptionFixture(t, s, 384<<20)
	a, src := stopLegacy(t, f, n, a)
	src.OwnerUID, src.Reclaim = "managed-app", "Delete"
	preview := func(peak int64) sc.AdoptionPlan {
		return testkit.Must(s.PreviewStorageAdoption(ctx, a, src, n.pool.ID, peak))(t)
	}
	if preview(16 << 20).Executable {
		t.Fatal("missing adoption policy accepted")
	}
	approveAdoptionPolicy(t, s, policy)
	if preview(512 << 20).Executable {
		t.Fatal("unfunded peak accepted")
	}
	v := preview(16 << 20)
	if !v.Executable || v.Grant < v.Peak || v.Grant > 384<<20 {
		t.Fatalf("invalid preview %+v", v)
	}
	r := reviewedAdoption(v)
	op := testkit.Must(s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: a.ID, TenantID: a.TenantID}, sc.Request{Adoption: &r}, v.Hash, "adoption:"+a.ID, "reviewed", "exact"))(t)
	op = queuetest.MustStart(t, s.OperationQueue(), op)
	next := a
	next.Spec = op.DesiredSpec.DeepCopy()
	target := testkit.Must(s.AppStoragePool(ctx, next))(t).Bindings[0]
	pvc := "00000000-0000-0000-0000-000000000010"
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, "", ""))(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, pvc, ""))(t)
	// WaitForFirstConsumer must produce a bound and independently checked
	// PV before the agent can receive its project grant.
	if _, err := s.RecordStorageClaim(ctx, a.TenantID, target, pvc, "new-pv"); err == nil {
		t.Fatal("unverified grant accepted")
	}
	n.execute(t, target, 4096, true)
	n.part.Snapshot.Root.Bytes, n.part.Snapshot.Root.Inodes = 4096, *n.part.Snapshot.Volumes[0].InodesUsed
	n.report(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, pvc, "new-pv"))(t)
	proof := StorageCutover{Legacy: &src, Target: target, CopySHA256: strings.Repeat("b1", 32)}
	mustNoErr(t, s.RecordAdoptionCopy(ctx, op, sc.CopyReceipt{PodUID: "helper", PVC: pvc, PV: target.PV, Finished: storageFixtureTime(t, s), Digest: proof.CopySHA256}))
	n.report(t)
	if _, err := s.CompleteStorageCapacity(op, a, proof); err == nil {
		t.Fatal("source still deletable")
	}
	protected := src.Retained()
	proof.Legacy = &protected
	testkit.Must(s.CompleteStorageCapacity(op, a, proof))(t)
	final := testkit.Must(s.GetApp(a.ID))(t)
	if final.Spec.PersistentStorage.ClaimName != target.Claim || final.Spec.Replicas != 0 || !final.Spec.PersistentStorage.UsesProjectQuota() {
		t.Fatal("unexpected cutover result")
	}
}
func TestSharedRootPostgresAdoption(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	f := nodeTenant(t, s, "db-workspace", 20)
	a := testkit.Must(s.CreateApp(f.policy.Tenant, f.project.ID, "consumer", "", model.AppSpec{Image: "registry.example/test:v1", RuntimeID: f.policy.Runtime, Replicas: 1}))(t)
	svc := testkit.Must(s.CreateBackingService(a.TenantID, a.ProjectID, "database", "", model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{ServiceName: "cold-primary", RuntimeID: f.policy.Runtime, Instances: 1, StorageSize: "5Gi", StorageClassName: sc.PostgresLegacyClass, Database: "db", User: "db", Password: "test-password"}}))(t)
	testkit.Must(s.BindBackingService(a.TenantID, a.ID, svc.ID, "postgres", nil))(t)
	n, policy := sharedAdoptionFixture(t, s, 2*storageGiB)
	approveAdoptionPolicy(t, s, policy)
	zero := 0
	stop := testkit.Must(s.CreateOperation(model.Operation{TenantID: a.TenantID, Type: model.OperationTypeScale, AppID: a.ID, DesiredReplicas: &zero}))(t)
	mustNoErr(t, testkit.Err(s.completeFixture(stop.ID, "", "disabled")))
	suspend := testkit.Must(s.CreateOperation(model.Operation{TenantID: a.TenantID, Type: model.OperationTypeDatabaseSuspend, AppID: a.ID, ServiceID: svc.ID}))(t)
	mustNoErr(t, testkit.Err(s.completeFixture(suspend.ID, "", "suspended")))
	a = testkit.Must(s.GetApp(a.ID))(t)
	svc = testkit.Must(s.GetBackingService(svc.ID))(t)
	pg := *svc.Spec.Postgres
	before := testkit.Must(s.GetTenantBillingSummary(a.TenantID))(t).ManagedCommitted
	src := sc.LegacySource{ServiceID: svc.ID, ServiceHash: sc.Digest(pg), Namespace: runtime.NamespaceForTenant(a.TenantID), Claim: pg.ServiceName + "-1", Cluster: pg.ServiceName, OwnerUID: "old-cluster", SystemID: "6712345678123456789", EndpointUID: "endpoint", PVC: "source", PVName: "old-pv", PV: "legacy", Class: pg.StorageClassName, Driver: "local.csi.openebs.io", Handle: "pg-lv", Filesystem: "ext4", Node: n.pool.Device.Node, UID: n.pool.Device.NodeUID, Reclaim: "Delete", Limit: 5 * storageGiB, Pods: &zero, Attachments: &zero}
	v := testkit.Must(s.PreviewStorageAdoption(ctx, a, src, n.pool.ID, 768<<20))(t)
	if !v.Executable || v.Grant < 768<<20 {
		t.Fatalf("unexpected blockers: %+v, grant=%d", v.Blockers, v.Grant)
	}
	r := reviewedAdoption(v)
	r.Approval.ServiceID, r.Approval.Resume, r.Approval.SystemID = svc.ID, true, src.SystemID
	req := sc.Request{Adoption: &r}
	create := func() model.Operation {
		return testkit.Must(s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: a.ID, TenantID: a.TenantID, ServiceID: svc.ID}, req, v.Hash, "adoption:"+a.ID, "reviewed", "exact"))(t)
	}
	op := create()
	if replay := create(); replay.ID != op.ID {
		t.Fatal("duplicated adoption")
	}
	op = queuetest.MustStart(t, s.OperationQueue(), op)
	if _, err := s.UnbindBackingService(a.Bindings[0].ID); err == nil {
		t.Fatal("changed binding during database copy")
	}
	if op.ServiceID != svc.ID || op.DesiredSpec.PersistentStorage != nil {
		t.Fatal("wrong owner")
	}
	owner := model.App{TenantID: a.TenantID, ID: svc.ID, Spec: model.AppSpec{RuntimeID: pg.RuntimeID, PersistentStorage: &model.AppPersistentStorageSpec{StorageClassName: sc.NodeElasticClass, StorageSize: pg.StorageSize, StorageReservation: "0", ClaimName: sc.PostgresTarget(op.ID) + "-1"}}}
	target := testkit.Must(s.AppStoragePool(ctx, owner))(t).Bindings[0]
	if target.AppID != svc.ID || target.Claim != owner.Spec.PersistentStorage.ClaimName {
		t.Fatal("wrong database claim")
	}
	pvc := "00000000-0000-0000-0000-000000000026"
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, "", ""))(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, pvc, ""))(t)
	if _, err := s.RecordStorageClaim(ctx, a.TenantID, target, pvc, "new-pv"); err == nil {
		t.Fatal("unverified database grant")
	}
	n.execute(t, target, 600<<20, true)
	n.part.Snapshot.Root.Bytes, n.part.Snapshot.Root.Inodes = 600<<20, *n.part.Snapshot.Volumes[0].InodesUsed
	n.report(t)
	target = testkit.Must(s.RecordStorageClaim(ctx, a.TenantID, target, pvc, "new-pv"))(t)
	retained := src.Retained()
	proof := StorageCutover{Legacy: &retained, Target: target, CopySHA256: strings.Repeat("b1", 32)}
	mustNoErr(t, s.RecordAdoptionCopy(ctx, op, sc.CopyReceipt{PodUID: "helper", PVC: pvc, PV: target.PV, Finished: storageFixtureTime(t, s), Digest: proof.CopySHA256}))
	n.report(t)
	if _, err := s.CompleteStorageCapacity(op, a, proof); err == nil {
		t.Fatal("cutover without SQL proof")
	}
	proof.Database = &PostgresCutover{SystemID: src.SystemID, Primary: target.Claim, ClusterUID: "target-cluster", EndpointUID: src.EndpointUID, PVC: pvc, Node: src.Node, PodUID: "primary-pod"}
	testkit.Must(s.CompleteStorageCapacity(op, a, proof))(t)
	final := testkit.Must(s.GetApp(a.ID))(t)
	next := testkit.Must(s.GetBackingService(svc.ID))(t)
	if next.Spec.Postgres.Suspended || sc.Digest(*next.Spec.Postgres) != sc.Digest(AdoptedPostgres(pg, src, op.ID)) || final.Spec.Replicas != 0 || final.Spec.PersistentStorage != nil || !final.HasServiceBinding(svc.ID) {
		t.Fatal("incorrect handoff")
	}
	after := testkit.Must(s.GetTenantBillingSummary(a.TenantID))(t).ManagedCommitted
	if before.StorageGibibytes != 5 || after.StorageGibibytes != before.StorageGibibytes {
		t.Fatalf("billing changed %d -> %d", before.StorageGibibytes, after.StorageGibibytes)
	}
	n.report(t)
	growing := nodeActive(t, s, owner)
	if growing.Placement.Target != 2*storageGiB || growing.Placement.Revision != target.Placement.Revision+1 {
		t.Fatalf("database lost grant priority: %+v", growing.Placement)
	}
	n.execute(t, growing, 600<<20, true)
	n.report(t)
	if nodeActive(t, s, owner).Placement.Confirmed != 2*storageGiB {
		t.Fatal("missing database grant readback")
	}
	for _, action := range []string{model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume} {
		lifecycle := testkit.Must(s.CreateOperation(model.Operation{TenantID: a.TenantID, Type: action, AppID: a.ID, ServiceID: svc.ID}))(t)
		mustNoErr(t, testkit.Err(s.completeFixture(lifecycle.ID, "", "lifecycle")))
		assertPostgresSuspended(t, s, svc.ID, action == model.OperationTypeDatabaseSuspend)
	}
	one := 1
	start := testkit.Must(s.CreateOperation(model.Operation{TenantID: a.TenantID, Type: model.OperationTypeScale, AppID: a.ID, DesiredReplicas: &one}))(t)
	mustNoErr(t, testkit.Err(s.completeFixture(start.ID, "", "running")))
	if testkit.Must(s.GetTenantBillingSummary(a.TenantID))(t).ManagedCommitted.StorageGibibytes != 5 {
		t.Fatal("grant or restart increased database billing")
	}
}
