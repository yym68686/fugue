package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

const storageGiB = int64(1 << 30)

type capacityFixture struct {
	s           *Store
	project     model.Project
	policy      sc.Policy
	updater     model.NodeUpdater
	observation sc.Observation
}

func newCapacityFixture(t *testing.T, authorized int64) *capacityFixture {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "capacity")
	project := mustCreateProject(t, s, tenant.ID, "capacity", "")
	_, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: authorized})
	mustNoErr(t, err)
	_, err = s.TopUpTenantBilling(tenant.ID, 5000, "capacity fixture")
	mustNoErr(t, err)
	u := model.NodeUpdater{ID: "fixture-updater", TenantID: tenant.ID, ClusterNodeName: "worker", RuntimeID: model.DefaultManagedRuntimeID, Status: model.NodeUpdaterStatusActive}
	_, err = s.db.Exec(`INSERT INTO fugue_node_updaters(id,tenant_id,runtime_id,cluster_node_name,status,token_prefix,token_hash,created_at,updated_at)
 VALUES($1,$2,$3,$4,$5,'fixture','fixture',now(),now())`, u.ID, u.TenantID, u.RuntimeID, u.ClusterNodeName, u.Status)
	mustNoErr(t, err)
	p := sc.Policy{Tenant: tenant.ID, Node: u.ClusterNodeName, NodeUID: "node-uid", Runtime: u.RuntimeID, Updater: u.ID, FS: "fs-id", VG: "vg-id",
		Elastic: 60 * storageGiB, Logical: 180 * storageGiB, MaxVolumes: 8, Inodes: 10000, Enabled: true, DefaultElastic: true, AllowReplacement: true}
	pool, err := s.ConfigureStoragePool(t.Context(), p)
	if err != nil {
		t.Fatalf("enroll fixture pool: %v", err)
	}
	ev := sc.Observation{NodeUID: p.NodeUID, FS: p.FS, VG: p.VG, FSTotal: p.Elastic, Device: p.Elastic, Free: 50 * storageGiB, TotalInodes: 100000, FreeInodes: 80000, VGTotal: 200 * storageGiB, VGFree: 50 * storageGiB, Extent: 4 << 20, Quota: true, Thick: true, Complete: true, Volumes: []sc.Volume{}}
	f := &capacityFixture{s: s, project: project, policy: pool.Policy, updater: u, observation: ev}
	f.report(t)
	return f
}

// Use the DB time domain for simulated device and operator timestamps.
// A container clock can differ from the host. Skew and delayed samples are
// exercised independently in TestStorageVerificationRequiresAcknowledgedRevision.
func storageFixtureTime(t *testing.T, s *Store) time.Time {
	t.Helper()
	var now time.Time
	mustNoErr(t, s.db.QueryRowContext(t.Context(), "SELECT clock_timestamp()").Scan(&now))
	return now.UTC()
}

func (f *capacityFixture) report(t *testing.T) {
	t.Helper()
	f.observation.At = storageFixtureTime(t, f.s)
	mustNoErr(t, f.s.ReportStoragePool(t.Context(), f.updater, f.observation))
}

func (f *capacityFixture) pool(t *testing.T) sc.Pool {
	t.Helper()
	return testkit.Must(f.s.StoragePool(t.Context(), f.policy.Tenant))(t)
}

func (f *capacityFixture) create(name string, limit string, r sc.Quantity) (model.App, error) {
	spec := model.AppSpec{RuntimeID: f.policy.Runtime, Image: "registry.example/test:1", Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{StorageSize: limit, StorageReservation: r, Mode: model.AppPersistentStorageModeMovableRWO,
			Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	return f.s.CreateApp(f.policy.Tenant, f.project.ID, name, "", spec)
}

func (f *capacityFixture) materialize(t *testing.T, b sc.Binding, uid string, project int64) sc.Binding {
	t.Helper()
	b = testkit.Must(f.s.RecordStorageClaim(t.Context(), f.policy.Tenant, b, "", ""))(t)
	b = testkit.Must(f.s.RecordStorageClaim(t.Context(), f.policy.Tenant, b, uid, ""))(t)
	if _, err := f.s.RecordStorageClaim(t.Context(), f.policy.Tenant, b, uid, "pv-"+uid); err == nil {
		t.Fatal("confirmed without node proof")
	}
	v := sc.Volume{PVC: uid, Backend: "backend-" + uid, Kind: b.Amount().Kind(), Limit: b.Limit, Project: project}
	if b.Reserved == 0 {
		used, inodes := int64(5000), int64(3)
		v.InodeLimit = f.policy.Inodes
		v.InodesUsed = &inodes
		v.Used = &used
	} else {
		v.Allocated = b.Limit
		f.observation.VGFree -= v.Allocated
	}
	f.observation.Volumes = append(f.observation.Volumes, v)
	f.report(t)
	got := testkit.Must(f.s.RecordStorageClaim(t.Context(), f.policy.Tenant, b, uid, "pv-"+uid))(t)
	if _, err := f.s.RecordStorageClaim(t.Context(), f.policy.Tenant, b, "other", "pv-"+uid); err == nil {
		t.Fatal("replaced a bound PVC UID")
	}
	return got
}

func TestStorageCapacityAdmissionSerializesLastExtents(t *testing.T) {
	f := newCapacityFixture(t, 150)
	results := make(chan error, 2)
	for _, name := range []string{"app-one", "app-two"} {
		go func() { _, err := f.create(name, "20Gi", "20Gi"); results <- err }()
	}
	successes := 0
	for range 2 {
		err := <-results
		var blocker *sc.Blocker
		if err == nil {
			successes++
		} else if !errors.As(err, &blocker) || blocker.Code != "storage_pool_insufficient" {
			t.Fatalf("unexpected admission: %v", err)
		}
	}
	pool := f.pool(t)
	if successes != 1 || pool.Holds != 20*storageGiB || len(pool.Bindings) != 1 {
		t.Fatalf("last extents double spent: %+v", pool)
	}
	// Another allocator spends 11 GiB after admission. The remaining
	// 39 GiB no longer covers both our request and the 20 GiB margin.
	f.observation.VGFree = 39 * storageGiB
	f.report(t)
	var blocker *sc.Blocker
	if _, err := f.s.RecordStorageClaim(t.Context(), f.policy.Tenant, pool.Bindings[0], "", ""); !errors.As(err, &blocker) || blocker.Code != "storage_pool_insufficient" {
		t.Fatalf("provisioning ignored actual headroom: %v", err)
	}
	f.observation.VGFree = 40 * storageGiB
	f.report(t)
	f.materialize(t, pool.Bindings[0], "first", 0)
	if p := f.pool(t); p.Holds != 0 || p.Reserved != 20*storageGiB {
		t.Fatalf("double accounting after readback: %+v", p)
	}
	if err := f.s.ReportStoragePool(t.Context(), f.updater, f.observation); err == nil {
		t.Fatal("duplicate observation accepted")
	}
}

func TestStorageCapacityContractLifecycle(t *testing.T) {
	f := newCapacityFixture(t, 100)
	ctx := context.Background()
	a := testkit.Must(f.create("a", "50Gi", ""))(t)
	b := testkit.Must(f.create("b", "50Gi", "0"))(t)
	if a.Spec.PersistentStorage.StorageReservation != "0" || a.Spec.PersistentStorage.StorageClassName != sc.ElasticClass {
		t.Fatalf("default omitted: %+v", a.Spec.PersistentStorage)
	}
	if _, err := f.create("partial", "20Gi", "5Gi"); err == nil {
		t.Fatal("partial admitted")
	}
	if _, err := f.create("oversized", "50Gi", "50Gi"); err == nil {
		t.Fatal("unauthorized full volume")
	}
	pool := f.pool(t)
	if len(pool.Bindings) != 2 || pool.LogicalUsed != 100*storageGiB || pool.Reserved != 0 {
		t.Fatalf("bad pool: %+v", pool)
	}
	first, _ := pool.Active(a.ID)
	second, _ := pool.Active(b.ID)
	source := f.materialize(t, first, "pvc-a", 501)
	f.materialize(t, second, "pvc-b", 502)
	usages := testkit.Must(f.s.StorageCapacityUsage(ctx, []model.App{a, b}))(t)
	if len(usages) != 2 || usages[a.ID].Used == nil || *usages[a.ID].Used != 5000 ||
		usages[b.ID].Limit == nil || *usages[b.ID].Limit != 50*storageGiB {
		t.Fatalf("project measurements lost in tenant list: %+v", usages)
	}
	wrong := a
	wrong.Spec = a.Spec.DeepCopy()
	wrong.Spec.PersistentStorage.ClaimName = "not-the-effective-claim"
	if len(testkit.Must(f.s.StorageCapacityUsage(ctx, []model.App{wrong}))(t)) != 0 {
		t.Fatal("presented usage for mismatched claim")
	}
	zero := 0
	stop := testkit.Must(f.s.CreateOperation(model.Operation{TenantID: a.TenantID, AppID: a.ID, Type: model.OperationTypeScale, DesiredReplicas: &zero}))(t)
	stop = queuetest.MustStart(t, f.s.OperationQueue(), stop)
	testkit.Must(f.s.CompleteManagedOperationGuarded(stop, nil, "", "stopped", nil, nil, nil))(t)
	a = testkit.Must(f.s.GetApp(a.ID))(t)
	bill := testkit.Must(f.s.GetTenantBillingSummary(f.policy.Tenant))(t)
	if bill.ManagedCommitted.StorageGibibytes != 60 {
		t.Fatalf("stopped elastic pool spent %d GiB", bill.ManagedCommitted.StorageGibibytes)
	}
	request := sc.Request{Size: "55Gi", Reservation: "0", AllowReplacement: true, AllowDowntime: true}
	plan := testkit.Must(f.s.StorageCapacity(ctx, a, request))(t)
	if plan.Plan == nil || !plan.Plan.Executable || plan.Effective.Used == nil || *plan.Effective.Used != 5000 || plan.Effective.Reserved == nil || *plan.Effective.Reserved != 0 {
		t.Fatalf("bad preview: %+v %+v", plan, plan.Plan)
	}
	request.Revision = &plan.Revision
	request.Digest = plan.Plan.Digest
	submit := func(key, hash string) (model.Operation, error) {
		return f.s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: a.ID, TenantID: a.TenantID}, request, plan.SpecHash, "app-action:"+a.ID, key, hash)
	}
	op := testkit.Must(submit("request", "hash"))(t)
	if duplicate := testkit.Must(submit("request", "hash"))(t); duplicate.ID != op.ID {
		t.Fatal("receipt replay issued a second operation")
	}
	if _, err := submit("request", "other"); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("key conflict: %v", err)
	}
	if _, err := f.s.CreateOperation(model.Operation{Type: model.OperationTypeDelete, AppID: a.ID, TenantID: a.TenantID}); err == nil {
		t.Fatal("concurrent delete was admitted")
	}
	op = queuetest.MustStart(t, f.s.OperationQueue(), op)
	baseline := testkit.Must(f.s.GetApp(a.ID))(t)
	if _, err := f.s.CompleteManagedOperationGuarded(op, &baseline, "", "", nil, nil, nil); err == nil {
		t.Fatal("published without verified copy")
	}
	var target sc.Binding
	for _, v := range f.pool(t).Bindings {
		if v.State == "preparing" && v.Operation == op.ID {
			target = v
		}
	}
	if target.Generation != 2 {
		t.Fatalf("missing prepared generation %+v", target)
	}
	target = f.materialize(t, target, "pvc-target", 503)
	proof := StorageCutover{Source: source, Target: target}
	if _, err := f.s.CompleteStorageCapacity(op, baseline, proof); err == nil {
		t.Fatal("missing digest passed")
	}
	proof.CopySHA256 = strings.Repeat("ab", 32)
	testkit.Must(f.s.CompleteStorageCapacity(op, baseline, proof))(t)
	updated := testkit.Must(f.s.GetApp(a.ID))(t)
	p := f.pool(t)
	active, _ := p.Active(a.ID)
	if active.Generation != 2 || active.ID != source.ID || updated.Spec.PersistentStorage.StorageSize != "55Gi" || updated.Spec.PersistentStorage.ClaimName != target.Claim {
		t.Fatalf("cutover lost identity %+v %+v", active, updated.Spec.PersistentStorage)
	}
	if _, err := submit("new-request", "new-hash"); err == nil {
		t.Fatal("accepted stale plan")
	}
	if duplicate := testkit.Must(submit("request", "hash"))(t); duplicate.ID != op.ID {
		t.Fatal("stale ETag blocked replay")
	}
	release := StorageReleaseConfirmation{ID: source.ID, Generation: 1, Claim: source.Claim, PVC: source.PVC, PV: source.PV, Backend: source.Backend, Project: source.Project, Verified: true, Evidence: "maintenance ticket"}
	f.report(t)
	if _, err := f.s.ConfirmStorageRelease(ctx, a.TenantID, release); err == nil {
		t.Fatal("released storage that is still present")
	}
	f.observation.Volumes = f.observation.Volumes[1:]
	f.report(t)
	for range 2 {
		result := testkit.Must(f.s.ConfirmStorageRelease(ctx, a.TenantID, release))(t)
		if result.LogicalUsed != 105*storageGiB || len(result.Bindings) != 2 {
			t.Fatalf("wrong release %+v", result)
		}
	}
	disabled := f.policy
	disabled.Enabled = false
	testkit.Must(f.s.ConfigureStoragePool(ctx, disabled))(t)
	if _, err := f.create("closed", "1Gi", "0"); err == nil {
		t.Fatal("closed policy accepted explicit R")
	}
	read := testkit.Must(f.s.StorageCapacity(ctx, updated, sc.Request{}))(t)
	if read.Effective.State != "verified" || len(read.Capabilities.Choices) != 0 {
		t.Fatalf("closing rollout invalidated existing volume %+v", read)
	}
}

func TestStorageCapacityImportResolvesDefaultBeforeSerialization(t *testing.T) {
	f := newCapacityFixture(t, 100)
	spec := model.AppSpec{Image: "registry.example/test:1", RuntimeID: f.policy.Runtime, Replicas: 1}
	app := testkit.Must(f.s.CreateApp(f.policy.Tenant, f.project.ID, "import", "", spec))(t)
	desired := app.Spec.DeepCopy()
	desired.PersistentStorage = &model.AppPersistentStorageSpec{
		StorageSize: "10Gi", StorageClassName: "fugue-local-rwo", DefaultedClass: true,
		Mode: model.AppPersistentStorageModeMovableRWO, Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}},
	}
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/source", BuildStrategy: model.AppBuildStrategyBuildpacks}
	op := testkit.Must(f.s.CreateOperation(model.Operation{Type: model.OperationTypeImport, AppID: app.ID, TenantID: app.TenantID, DesiredSpec: &desired, DesiredSource: &source}))(t)
	persisted := testkit.Must(f.s.GetOperation(op.ID))(t)
	storage := persisted.DesiredSpec.PersistentStorage
	if storage.StorageReservation != "0" || storage.StorageClassName != sc.ElasticClass || storage.ClaimName != "" || len(f.pool(t).Bindings) != 0 {
		t.Fatalf("build must preserve the selected class without allocating: %+v", storage)
	}
	testkit.Must(cancelOperationForTest(f.s, op, "finish import fixture"))(t)
	desired.PersistentStorage.DefaultedClass = false
	op = testkit.Must(f.s.CreateOperation(model.Operation{Type: model.OperationTypeImport, AppID: app.ID, TenantID: app.TenantID, DesiredSpec: &desired, DesiredSource: &source}))(t)
	if ps := op.DesiredSpec.PersistentStorage; ps.StorageReservation != "" || ps.StorageClassName != "fugue-local-rwo" {
		t.Fatalf("rewrote explicitly pinned legacy class: %+v", ps)
	}
}

func TestStorageCapacityFirstEnablementAndRetention(t *testing.T) {
	f := newCapacityFixture(t, 100)
	ctx := t.Context()
	spec := model.AppSpec{Image: "registry.example/test:1", RuntimeID: f.policy.Runtime, Replicas: 1}
	a := testkit.Must(f.s.CreateApp(f.policy.Tenant, f.project.ID, "first", "", spec))(t)
	enable := func() model.Operation {
		desired := a.Spec.DeepCopy()
		desired.PersistentStorage = &model.AppPersistentStorageSpec{StorageSize: "10Gi", Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: sc.FullClass, Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}
		op := testkit.Must(f.s.CreateOperation(model.Operation{Type: model.OperationTypeDeploy, AppID: a.ID, TenantID: a.TenantID, DesiredSpec: &desired}))(t)
		if op.ID == "" || !firstStorageDeploy(op) || op.DesiredSpec.PersistentStorage.StorageReservation != "10Gi" {
			t.Fatalf("first enablement lacks a protected target: %v %+v", op.ID, op.DesiredSpec.PersistentStorage)
		}
		return op
	}
	first := enable()
	zero := 0
	if _, err := f.s.CreateOperation(model.Operation{Type: model.OperationTypeScale, AppID: a.ID, TenantID: a.TenantID, DesiredReplicas: &zero}); !errors.Is(err, ErrConflict) {
		t.Fatalf("scale raced the uncommitted initial grant: %v", err)
	}
	if _, err := f.s.CreateOperation(model.Operation{Type: model.OperationTypeDeploy, AppID: a.ID, TenantID: a.TenantID, DesiredSpec: first.DesiredSpec}); err == nil {
		t.Fatal("admitted duplicate target")
	}
	testkit.Must(cancelOperationForTest(f.s, first, "cancel before allocation"))(t)
	pool := f.pool(t)
	if len(pool.Bindings) != 1 || pool.Bindings[0].State != "retained" || pool.Holds != 10*storageGiB {
		t.Fatalf("cancellation lost potential allocation: %+v", pool)
	}
	a = testkit.Must(f.s.GetApp(a.ID))(t)
	if a.Spec.PersistentStorage != nil {
		t.Fatal("canceled intent published to workload")
	}
	op := enable()
	op = queuetest.MustStart(t, f.s.OperationQueue(), op)
	baseline := testkit.Must(f.s.GetApp(a.ID))(t)
	if _, err := f.s.CompleteManagedOperationGuarded(op, &baseline, "", "", nil, nil, nil); err == nil {
		t.Fatal("activated before materialization")
	}
	for _, b := range f.pool(t).Bindings {
		if b.Operation == op.ID {
			f.materialize(t, b, "pvc-first", 0)
		}
	}
	testkit.Must(f.s.CompleteManagedOperationGuarded(op, &baseline, "", "", nil, nil, nil))(t)
	a = testkit.Must(f.s.GetApp(a.ID))(t)
	active, ok := f.pool(t).Active(a.ID)
	if !ok || active.Operation != op.ID || a.Spec.PersistentStorage == nil || a.Spec.PersistentStorage.ClaimName != active.Claim {
		t.Fatalf("guarded activation %+v %+v", active, a.Spec.PersistentStorage)
	}
	checkBudget := func() {
		t.Helper()
		bill := testkit.Must(f.s.GetTenantBillingSummary(f.policy.Tenant))(t)
		tx := testkit.Must(f.s.db.BeginTx(ctx, nil))(t)
		defer tx.Rollback()
		snapshot := testkit.Must(f.s.pgLoadBillingSummaryInputsTx(ctx, tx, []string{a.TenantID}))(t)
		if bill.ManagedCommitted.StorageGibibytes != 80 || snapshot.StorageCommitments[a.TenantID] != 80 {
			t.Fatalf("retained+active+elastic charges changed: %d %v", bill.ManagedCommitted.StorageGibibytes, snapshot.StorageCommitments)
		}
	}
	checkBudget()
	rm := testkit.Must(f.s.CreateOperation(model.Operation{Type: model.OperationTypeDelete, AppID: a.ID, TenantID: a.TenantID}))(t)
	rm = queuetest.MustStart(t, f.s.OperationQueue(), rm)
	testkit.Must(f.s.CompleteManagedOperationGuarded(rm, nil, "", "", nil, nil, nil))(t)
	for _, b := range f.pool(t).Bindings {
		if b.State != "retained" {
			t.Fatalf("did not retain %+v", b)
		}
	}
	checkBudget()
}
