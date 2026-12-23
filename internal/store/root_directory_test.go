package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func rootFixture(t *testing.T, s *Store, name string) *storageNodeFixture {
	t.Helper()
	node := unreportedRoot(t, s, name)
	node.enroll(t)
	return node
}

func unreportedRoot(t *testing.T, s *Store, name string) *storageNodeFixture {
	t.Helper()
	node := unreportedStorageNode(t, s, name, false)
	d, o := &node.part.Device, &node.part.Snapshot
	d.PVs, d.VG, d.LV = []string{}, "", ""
	d.Root = &sc.RootDirectory{HostID: "a23d006bb020a81dfd1afa15968e07dcae8a9e0016934b97496d839b8aac8fea", Directory: 21, Reserve: 11 * storageGiB, Budget: storageGiB, Inodes: 10000, Image: 28, ImageBytes: 8 * storageGiB}
	d.Capabilities = []string{"boot_guard", sc.EagerAllocation, "ext4_project", "idmap", sc.RootProject, sc.GrantTask}
	o.Root = &sc.RootUsage{Growth: 6 * storageGiB}
	o.VG, o.VGTotal, o.VGFree, o.Extent, o.Thick = "", 0, 0, 0, false
	// The native filesystem size need not be a multiple of 1 MiB.
	o.FSTotal -= 4096
	o.Device = o.FSTotal
	o.Free = 22 * storageGiB
	if err := authorizeStorageMedia(t.Context(), s.db, node.id, d.Node, d.Runtime, sc.GrantTask, []byte(`{"root_directory":{}}`)); err == nil {
		t.Fatal("updater without directory support accepted")
	}
	_, err := s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json='["storage_grant_v2","root_project_v1"]' WHERE id=$1`, node.id)
	mustNoErr(t, err)
	return node
}

func TestRootDirectoryUpgradePreservesDedicatedMedia(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	node := nodeFixture(t, s, "old")
	// Reproduce the previous table on a populated, isolated database.
	_, err := s.db.Exec(`ALTER TABLE fugue_storage_node_pools
 DROP CONSTRAINT fugue_storage_media_kind, ALTER COLUMN vg_uuid SET NOT NULL,
 ALTER COLUMN lv_uuid SET NOT NULL`)
	mustNoErr(t, err)
	for range 2 {
		_, err = s.db.Exec(schemamigrate.StorageCapacitySQL)
		mustNoErr(t, err)
	}
	rootFixture(t, s, "new")
	p := testkit.Must(s.StorageNodePool(t.Context(), node.pool.ID))(t)
	if p.Device.Root != nil || p.Fingerprint != node.pool.Fingerprint || p.State != "ready" || !p.Attached {
		t.Fatal("dedicated device changed during upgrade")
	}
	if _, err = s.db.Exec(`UPDATE fugue_storage_node_pools SET vg_uuid=NULL WHERE pool_id=$1`, p.ID); err == nil {
		t.Fatal("dedicated VG identity became optional")
	}
}

func TestRootDirectoryDefaultOnlyOnDelegatedProfile(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	owner := nodeTenant(t, s, "pilot", 20)
	outside := nodeTenant(t, s, "outside", 20)
	target := rootFixture(t, s, "worker")
	other := nodeFixture(t, s, "linear")
	var real int
	mustNoErr(t, s.db.QueryRowContext(ctx, `SELECT count(*) FROM fugue_storage_node_pools WHERE vg_uuid IS NOT NULL OR lv_uuid IS NOT NULL`).Scan(&real))
	if real != 1 {
		t.Fatalf("invented LVM identities: %d", real)
	}
	policy := sc.Disabled(model.DefaultManagedRuntimeID)
	policy.Stage, policy.Contract = "default", "shared_ceiling"
	policy.Include = sc.PilotTenants{owner.policy.Tenant}
	policy.Capabilities = []string{sc.RootProject}
	policy.RootNodeUID = target.part.Device.NodeUID
	change := sc.PolicyUpdate{Preview: true, Policy: policy}
	preview := testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &change))(t)
	if preview.Ready != 1 || preview.Eligible != 1 || preview.Changed != 1 || preview.Registered != 2 {
		t.Fatal(preview)
	}
	change.Preview, change.Digest = false, preview.Digest
	_ = testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &change))(t)
	// The API supplies the movable fallback before entering the store.
	// An excluded workspace must keep that fallback, not an empty class.
	spec := model.AppSpec{RuntimeID: policy.Runtime, Replicas: 1, Image: "registry.example/workload:1",
		PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO,
			StorageClassName: "fugue-workspace-rwo", DefaultedClass: true, StorageSize: "1Gi",
			Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	legacy := testkit.Must(s.CreateApp(outside.policy.Tenant, outside.project.ID, "unselected", "", spec))(t)
	if legacy.Spec.PersistentStorage.StorageClassName != "fugue-workspace-rwo" {
		t.Fatal("unselected tenant changed contract")
	}
	if _, err := owner.create("over", "10Gi", ""); err == nil {
		t.Fatal("accepted more than the directory budget")
	}
	app := testkit.Must(owner.create("auto", "1Gi", ""))(t)
	b := nodeActive(t, s, app)
	if b.Placement.Source != "runtime_default" || b.Class() != sc.NodeElasticClass || b.Reserved != 0 || b.Limit != storageGiB || b.Placement.Target <= 0 || b.Placement.Target >= b.Limit {
		t.Fatal(b)
	}
	if err := s.AssignStorage(ctx, app, b, other.pool.Device.Node, other.pool.Device.NodeUID); err == nil {
		t.Fatal("assigned on another node profile")
	}
	// An accepted but still unplaced order cannot outrun withdrawal.
	setFreeze := func(frozen bool) {
		t.Helper()
		current := testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, nil))(t).Current
		current.Freeze = frozen
		update := sc.PolicyUpdate{Policy: current, Preview: true}
		quote := testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &update))(t)
		update.Preview, update.Digest = false, quote.Digest
		_ = testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &update))(t)
	}
	setFreeze(true)
	if err := s.AssignStorage(ctx, app, b, target.pool.Device.Node, target.pool.Device.NodeUID); err == nil {
		t.Fatal("assigned after freeze")
	}
	setFreeze(false)
	const pvc = "00000000-0000-0000-0000-000000000011"
	b = target.claim(t, app, pvc)
	target.execute(t, b, 4096, true)
	target.part.Snapshot.Root.Bytes = 4096
	target.part.Snapshot.Root.Inodes = 1
	target.report(t)
	active := testkit.Must(s.RecordStorageClaim(ctx, app.TenantID, b, pvc, "pv-"+pvc))(t)
	if active.PVC != pvc || active.Placement.Ack == 0 || active.Placement.Confirmed != b.Placement.Target {
		t.Fatal(active)
	}
	if _, err := owner.create("extra", "1Gi", ""); err == nil {
		t.Fatal("second project admitted")
	}
	// The host image expands. Existing grants remain recoverable but new
	// writes cannot be authorized from a depleted parent filesystem.
	target.part.Snapshot.Free = 12 * storageGiB
	target.report(t)
	pool := testkit.Must(s.AppStoragePool(ctx, app))(t)
	if _, err := pool.VerifyBinding(active, storageFixtureTime(t, s)); err != nil {
		t.Fatal(err)
	}
	if pool.Node.Pool.CanGrow(sc.BlockUnit) == nil {
		t.Fatal("legacy growth ignored")
	}
}
