package store

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

type storageNodeFixture struct {
	s    *Store
	id   string
	part sc.InventoryPart
	pool sc.NodePool
}

func nodeFixture(t *testing.T, s *Store, name string) *storageNodeFixture {
	t.Helper()
	return makeNodeFixture(t, s, name, false)
}
func makeNodeFixture(t *testing.T, s *Store, name string, account bool) *storageNodeFixture {
	t.Helper()
	f := unreportedStorageNode(t, s, name, account)
	f.enroll(t)
	return f
}

func unreportedStorageNode(t *testing.T, s *Store, name string, account bool) *storageNodeFixture {
	t.Helper()
	f := &storageNodeFixture{s: s, id: "up-" + name}
	for _, q := range []string{
		`INSERT INTO fugue_node_keys(id,label,prefix,hash,scope,status,created_at,updated_at)
 VALUES('key-'||$1,$1,'fixture',$1,'platform-node','active',now(),now())`,
		`INSERT INTO fugue_machines(id,name,scope,connection_mode,status,node_key_id,cluster_node_name,created_at,updated_at)
 VALUES('m-'||$1,$1,'platform-node','cluster','active','key-'||$1,$1,now(),now())`,
		`INSERT INTO fugue_node_updaters(id,node_key_id,machine_id,cluster_node_name,status,token_prefix,token_hash,capabilities_json,created_at,updated_at)
 VALUES('up-'||$1,'key-'||$1,'m-'||$1,$1,'active','fixture',$1,'["storage_grant_v2"]',now(),now())`,
	} {
		_, err := s.db.Exec(q, name)
		mustNoErr(t, err)
	}
	d := sc.Device{Runtime: model.DefaultManagedRuntimeID, Cluster: "isolated", Node: name, NodeUID: "uid-" + name, Epoch: "epoch-" + name, PVs: []string{"pv-" + name}, VG: "vg-" + name, LV: "lv-" + name, FS: "fs-" + name, Device: "253:2", Driver: sc.NodeDriver, Capabilities: []string{"boot_guard", "ext4_project", "idmap", "linear_lv", sc.GrantTask}}
	f.part = sc.InventoryPart{Schema: 2, Device: d, Parts: 1, Revisions: map[string]int64{}, Cleared: []int64{}, Snapshot: sc.Observation{
		NodeUID: d.NodeUID, FS: d.FS, VG: d.VG, FSTotal: 60 * storageGiB, Device: 60 * storageGiB, Free: 50 * storageGiB, TotalInodes: 100000, FreeInodes: 80000,
		VGTotal: 200 * storageGiB, VGFree: 70 * storageGiB, Extent: 4 << 20, Quota: true, Thick: true, Complete: true, Volumes: []sc.Volume{}}}
	if account {
		_, err := s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json='["storage_grant_v2","storage_account_v3"]' WHERE id=$1`, f.id)
		mustNoErr(t, err)
		f.part.Schema = 3
		f.part.Device.Capabilities = []string{"boot_guard", sc.EagerAllocation, "ext4_project", "idmap", "linear_lv", sc.AccountTask, sc.GrantTask}
		o := &f.part.Snapshot
		o.VGTotal = 360 * storageGiB
		o.FSTotal = 200 * storageGiB
		o.Device = o.FSTotal
		o.Free = 190 * storageGiB
	}
	return f
}
func (f *storageNodeFixture) enroll(t *testing.T) {
	t.Helper()
	f.report(t)
	if f.pool.State != "discovered" {
		t.Fatal(f.pool)
	}
	f.transition(t, "verifying")
	f.report(t)
	f.transition(t, "ready")
}
func (f *storageNodeFixture) transition(t *testing.T, state string) {
	t.Helper()
	limits := sc.PoolLimits{Device: f.part.Snapshot.Device, Logical: 500 * storageGiB, MaxVolumes: 100, Inodes: 10000}
	if root := f.part.Device.Root; root != nil {
		limits.Logical, limits.MaxVolumes, limits.Inodes = root.Budget, 1, root.Inodes
	}
	if f.part.Schema == 3 {
		limits.Sellable = 160 * storageGiB
		limits.SellableInodes = 60000
	}
	f.pool = testkit.Must(f.s.ConfigureStorageNodePool(t.Context(), f.pool.ID, sc.PoolUpdate{Revision: f.pool.Revision, Fingerprint: f.pool.Fingerprint, Limits: limits, State: state, Evidence: "isolated driver evidence"}))(t)
}

func (f *storageNodeFixture) report(t *testing.T) {
	t.Helper()
	if f.pool.ID != "" {
		f.pool = testkit.Must(f.s.StorageNodePool(t.Context(), f.pool.ID))(t)
	}
	f.part.Sequence++
	f.part.Domain = f.pool.Domain
	f.part.Allocation = f.pool.Allocation
	f.part.Count = int64(len(f.part.Snapshot.Volumes) + len(f.part.Accounts) + len(f.part.Members))
	f.part.Snapshot.At = storageFixtureTime(t, f.s)
	f.part.Digest = f.part.Checksum()
	r := testkit.Must(f.s.ReportStorageInventory(t.Context(), f.id, f.part))(t)
	if r.Published != f.part.Sequence {
		t.Fatalf("unpublished: %+v", r)
	}
	f.pool = testkit.Must(f.s.StorageNodePool(t.Context(), r.Pool))(t)
	if f.part.Schema == 3 {
		mustNoErr(t, f.s.ReconcileAccountStorage(t.Context(), r.Domain, r.Published))
	} else {
		mustNoErr(t, f.s.ReconcileStorageGrants(t.Context(), r.Domain, r.Published))
	}
}
func (f *storageNodeFixture) policy(t *testing.T, stage string, window int64) {
	t.Helper()
	current := testkit.Must(f.s.ReviewStoragePolicy(t.Context(), f.part.Device.Runtime, nil))(t).Current
	current.Stage = stage
	current.Percent = 100
	current.AllowFull = true
	current.AllowReplacement = true
	current.Contract = "shared_ceiling"
	if f.part.Schema == 3 {
		current.Contract = sc.AccountContract
		current.DefaultMode = sc.AccountContract
		current.AllowFull = false
		current.AllowReplacement = false
	}
	current.Window = window
	req := sc.PolicyUpdate{Preview: true, Policy: current}
	review := testkit.Must(f.s.ReviewStoragePolicy(t.Context(), current.Runtime, &req))(t)
	req.Preview = false
	req.Digest = review.Digest
	_ = testkit.Must(f.s.ReviewStoragePolicy(t.Context(), current.Runtime, &req))(t)
	if _, err := f.s.ReviewStoragePolicy(t.Context(), current.Runtime, &req); err == nil {
		t.Fatal("stale approval accepted")
	}
}
func nodeTenant(t *testing.T, s *Store, name string, limit int64) *capacityFixture {
	t.Helper()
	tenant := mustCreateTenant(t, s, name)
	project := mustCreateProject(t, s, tenant.ID, name, "")
	_, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: limit})
	mustNoErr(t, err)
	_, err = s.TopUpTenantBilling(tenant.ID, 5000, "isolated workload")
	mustNoErr(t, err)
	return &capacityFixture{s: s, policy: sc.Policy{Tenant: tenant.ID, Runtime: model.DefaultManagedRuntimeID}, project: project}
}
func nodeActive(t *testing.T, s *Store, a model.App) sc.Binding {
	t.Helper()
	p := testkit.Must(s.AppStoragePool(t.Context(), a))(t)
	b, ok := p.Active(a.ID)
	if !ok {
		t.Fatal("missing node volume")
	}
	return b
}
func (f *storageNodeFixture) claim(t *testing.T, a model.App, pvc string) sc.Binding {
	t.Helper()
	b := nodeActive(t, f.s, a)
	mustNoErr(t, f.s.AssignStorage(t.Context(), a, b, f.pool.Device.Node, f.pool.Device.NodeUID))
	b = nodeActive(t, f.s, a)
	b = testkit.Must(f.s.RecordStorageClaim(t.Context(), a.TenantID, b, "", ""))(t)
	b = testkit.Must(f.s.RecordStorageClaim(t.Context(), a.TenantID, b, pvc, ""))(t)
	if _, err := f.s.RecordStorageClaim(t.Context(), a.TenantID, b, pvc, "pv-"+pvc); err == nil {
		t.Fatal("unverified writer admitted")
	}
	return b
}
func (f *storageNodeFixture) execute(t *testing.T, b sc.Binding, used int64, complete bool) {
	t.Helper()
	tasks := testkit.Must(f.s.PendingStorageGrants(t.Context(), f.id, 10))(t)
	if len(tasks) != 1 {
		t.Fatalf("wanted one outstanding grant: %+v", tasks)
	}
	task := testkit.Must(f.s.UpdateStorageGrantTask(t.Context(), f.id, tasks[0].ID, model.NodeUpdateTaskStatusRunning))(t)
	if task.Payload["project_id"] != strconv.FormatInt(b.Project, 10) || task.Payload["pvc_uid"] != b.PVC || task.Payload["node_epoch"] != f.pool.Device.Epoch {
		t.Fatal("cross-generation command")
	}
	if complete {
		_ = testkit.Must(f.s.UpdateStorageGrantTask(t.Context(), f.id, task.ID, model.NodeUpdateTaskStatusCompleted))(t)
	}
	f.part.Revisions[b.PVC] = b.Placement.Revision
	inodes := int64(1)
	vol := sc.Volume{PVC: b.PVC, Backend: fmt.Sprintf("%s:%d:1", f.pool.Device.FS, b.Project), Limit: b.Placement.Target, Project: b.Project, Used: &used, Kind: sc.Project, InodeLimit: 10000, InodesUsed: &inodes}
	for i, v := range f.part.Snapshot.Volumes {
		if v.PVC == b.PVC {
			f.part.Snapshot.Volumes[i] = vol
			return
		}
	}
	f.part.Snapshot.Volumes = append(f.part.Snapshot.Volumes, vol)
}
func (f *storageNodeFixture) materialize(t *testing.T, a model.App, pvc string) sc.Binding {
	t.Helper()
	b := f.claim(t, a, pvc)
	f.execute(t, b, 4096, true)
	f.report(t)
	if _, err := f.s.RecordStorageClaim(t.Context(), a.TenantID, b, pvc, "replacement"); err == nil {
		t.Fatal("accepted replacement PV during grant readback")
	}
	return testkit.Must(f.s.RecordStorageClaim(t.Context(), a.TenantID, b, pvc, "pv-"+pvc))(t)
}

func TestNodeStorageMixedLegacyAndSharedBudget(t *testing.T) {
	ctx := t.Context()
	f := newCapacityFixture(t, 61)
	first := testkit.Must(f.create("legacy", "5Gi", ""))(t)
	n := nodeFixture(t, f.s, "mixed")
	n.policy(t, "default", 512<<20-4096)
	for _, name := range []string{"alpha", "beta"} {
		a := testkit.Must(f.create(name, "50Gi", ""))(t)
		if a.Spec.PersistentStorage.StorageClassName != sc.NodeElasticClass {
			t.Fatal("runtime default did not select the node pool")
		}
	}
	if _, err := f.create("overflow", "1Gi", "0"); err == nil {
		t.Fatal("old pool commitment lost")
	}
	ledger := testkit.Must(f.s.TenantStorageCapacity(ctx, first.TenantID))(t)
	summary := testkit.Must(f.s.GetTenantBillingSummary(first.TenantID))(t)
	if len(ledger.Bindings) != 2 || ledger.Legacy != 60*storageGiB || ledger.Budget.Authorized != 61*storageGiB || ledger.Budget.Available != 0 || summary.ManagedCommitted.StorageGibibytes != 61 {
		t.Fatalf("legacy pool or shared grants double charged: %+v, %+v", ledger, summary.ManagedCommitted)
	}
	legacy := testkit.Must(f.s.AppStoragePool(ctx, first))(t)
	b, ok := legacy.Active(first.ID)
	if !ok || b.Class() != sc.ElasticClass || legacy.Node != nil || len(legacy.Bindings) != 1 {
		t.Fatalf("pilot contract changed: %+v", legacy)
	}
}

func TestNodeStorageCrossTenantAndCrossNode(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	x := nodeFixture(t, s, "one")
	y := nodeFixture(t, s, "two")
	x.policy(t, "default", 30*storageGiB-4096)
	alice, bob := nodeTenant(t, s, "alice", 60), nodeTenant(t, s, "bob", 60)
	a := testkit.Must(alice.create("a", "50Gi", ""))(t)
	b := testkit.Must(alice.create("b", "50Gi", "0"))(t)
	c := testkit.Must(bob.create("c", "50Gi", ""))(t)
	if _, err := s.StoragePool(ctx, a.TenantID); !errors.Is(err, ErrNotFound) {
		t.Fatal("a tenant pool was required", err)
	}
	before := testkit.Must(s.GetTenantBillingSummary(a.TenantID))(t)
	if before.ManagedCommitted.StorageGibibytes != 60 || before.HourlyRateMicroCents != 0 {
		t.Fatalf("pending grants incorrectly activated billing: %+v", before)
	}
	if _, err := alice.create("blocked", "1Gi", ""); err == nil {
		t.Fatal("authorized over cap")
	}
	one := x.materialize(t, a, "pvc-a")
	two := y.materialize(t, b, "pvc-b")
	three := x.materialize(t, c, "pvc-c")
	if one.Project == three.Project || one.Project != two.Project || one.Placement.Domain != three.Placement.Domain || one.Placement.Domain == two.Placement.Domain {
		t.Fatal(one, two, three)
	}
	if err := s.AssignStorage(ctx, a, one, y.pool.Device.Node, y.pool.Device.NodeUID); err == nil {
		t.Fatal("moved existing assignment")
	}
	cap := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t)
	if cap.Budget.Used == nil || *cap.Budget.Used != 8192 || cap.Budget.Available != 0 || len(cap.Bindings) != 2 || cap.Legacy != 0 {
		t.Fatalf("wrong tenant exposure %+v", cap)
	}
	after := testkit.Must(s.GetTenantBillingSummary(a.TenantID))(t)
	if after.HourlyRateMicroCents == 0 {
		t.Fatal("verified delivery did not activate billing")
	}
	view := testkit.Must(s.StorageCapacity(ctx, a, sc.Request{}))(t)
	if view.Effective.Shared != nil || view.Effective.WriteHeadroom == nil || *view.Effective.Limit != 30*storageGiB || view.Desired.Size != "50Gi" || view.Policy.Source != "runtime_default" {
		t.Fatalf("unsafe projection: %+v", view)
	}
	spoof := a
	spoof.TenantID = c.TenantID
	usage := testkit.Must(s.StorageCapacityUsage(ctx, []model.App{spoof, b, c, c}))(t)
	if len(usage) != 2 || usage[a.ID].Used != nil || *usage[b.ID].Used != 4096 {
		t.Fatal("cross-tenant join or missing evidence")
	}
	if _, err := s.UpdateTenantBilling(a.TenantID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: 59}); err == nil {
		t.Fatal("lowered cap below grants")
	}
	x.policy(t, "disabled", 30*storageGiB-4096)
	if v := testkit.Must(s.StorageCapacity(ctx, a, sc.Request{}))(t); v.Effective.State != "verified" {
		t.Fatal("policy change reclassified existing contract")
	}
	if _, err := alice.create("explicit", "1Gi", "0"); err == nil {
		t.Fatal("disabled explicit request fell back")
	}
	_, err := s.db.Exec(schemamigrate.StorageCapacitySQL)
	mustNoErr(t, err)
	_, err = s.db.Exec(`UPDATE fugue_node_updaters SET status='revoked' WHERE id=$1`, x.id)
	mustNoErr(t, err)
	usage = testkit.Must(s.StorageCapacityUsage(ctx, []model.App{a, b, c}))(t)
	if len(usage) != 1 || usage[b.ID].Used == nil || *usage[b.ID].Used != 4096 {
		t.Fatalf("withdrawn device affected the wrong claims: %+v", usage)
	}
	unknown := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t)
	if unknown.Budget.Unknown != 1 || unknown.Budget.Used != nil || unknown.Budget.Authorized != cap.Budget.Authorized {
		t.Fatalf("withdrawn observation changed grants or reported stale use: %+v", unknown.Budget)
	}
}

func TestNodeStorageUsageReadsOnlyPublishedEvidence(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	n := nodeFixture(t, s, "joined")
	n.policy(t, "default", storageGiB)
	f := nodeTenant(t, s, "reader", 10)
	a := testkit.Must(f.create("a", "2Gi", ""))(t)
	b := testkit.Must(f.create("b", "2Gi", ""))(t)
	one := n.materialize(t, a, "pvc-one")
	n.materialize(t, b, "pvc-two")
	for _, query := range []string{
		"UPDATE fugue_storage_volume_evidence SET sequence=sequence-1",
		"DELETE FROM fugue_storage_volume_evidence",
	} {
		_, err := s.db.Exec(query+" WHERE domain_id=$1 AND pvc_uid=$2", one.Placement.Domain, one.PVC)
		mustNoErr(t, err)
		usage := testkit.Must(s.StorageCapacityUsage(ctx, []model.App{a, b}))(t)
		if len(usage) != 1 || usage[b.ID].Used == nil || usage[a.ID].Used != nil {
			t.Fatalf("unpublished observation leaked or hid its neighbor: %+v", usage)
		}
		budget := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t)
		if len(budget.Bindings) != 2 || budget.Budget.Unknown != 1 || budget.Budget.Used != nil || budget.Budget.Authorized != 2*(storageGiB+sc.BlockUnit) {
			t.Fatalf("lost authorization when evidence became unavailable: %+v", budget)
		}
	}
}

func TestNodeStorageGrantRaceAndLostReceipt(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	x := nodeFixture(t, s, "east")
	y := nodeFixture(t, s, "west")
	x.policy(t, "default", 8*storageGiB-4096)
	owner := nodeTenant(t, s, "quota", 26)
	a := testkit.Must(owner.create("a", "50Gi", ""))(t)
	b := testkit.Must(owner.create("b", "50Gi", ""))(t)
	x.materialize(t, a, "pvc-a")
	y.materialize(t, b, "pvc-b")
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, f := range []*storageNodeFixture{x, y} {
		*f.part.Snapshot.Volumes[0].Used = 8 * storageGiB
		f.part.Allocation = testkit.Must(s.StorageNodePool(ctx, f.pool.ID))(t).Allocation
		f.part.Sequence++
		f.part.Snapshot.At = storageFixtureTime(t, f.s)
		f.part.Digest = f.part.Checksum()
		_ = testkit.Must(s.ReportStorageInventory(ctx, f.id, f.part))(t)
		wg.Add(1)
		go func() { defer wg.Done(); errs <- s.ReconcileStorageGrants(ctx, f.pool.Domain, f.part.Sequence) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		mustNoErr(t, err)
	}
	cap := testkit.Must(s.TenantStorageCapacity(ctx, a.TenantID))(t)
	if cap.Budget.Authorized != 26*storageGiB || cap.Budget.Available != 0 {
		t.Fatalf("cross-node race: %+v", cap)
	}
	for i, f := range []*storageNodeFixture{x, y} {
		app := []model.App{a, b}[i]
		grant := nodeActive(t, s, app)
		if grant.Placement.Target <= 8*storageGiB || grant.Placement.Confirmed != 8*storageGiB {
			t.Fatal("lost pending target", grant)
		}
		f.execute(t, grant, 8*storageGiB, false)
		f.report(t)
		ack := nodeActive(t, s, app)
		if ack.Placement.Ack != grant.Placement.Revision || ack.Placement.Confirmed != grant.Placement.Target {
			t.Fatal("kernel readback did not recover receipt")
		}
	}
}
