package store

import (
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestDelegatedStorageRequiresExactInternalHost(t *testing.T) {
	t.Run("dedicated", func(t *testing.T) { testDelegatedStorage(t, nodeFixture) })
	t.Run("directory", func(t *testing.T) { testDelegatedStorage(t, rootFixture) })
}

func testDelegatedStorage(t *testing.T, fixture func(*testing.T, *Store, string) *storageNodeFixture) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "owner")
	n := fixture(t, s, "compute")
	bindOwnedFixture(t, s, tenant.ID)
	check := func(want bool) {
		t.Helper()
		p := testkit.Must(s.StorageNodePool(ctx, n.pool.ID))(t)
		if p.Attached != want {
			t.Fatalf("attached %v wanted %v", p.Attached, want)
		}
		if !want && p.Fresh(p.Snapshot.At) == nil {
			t.Fatal("stale delegation remained usable through a recent observation")
		}
		if err := authorizeStorageUpdater(ctx, s.db, n.id, "compute", model.DefaultManagedRuntimeID); (err == nil) != want {
			t.Fatalf("grant authority mismatch %v", err)
		}
	}
	check(false)
	req := StorageDelegation{Tenant: tenant.ID, Machine: "m-compute", Owner: "owned", Key: "key-compute", Device: n.part.Device, Evidence: "owner-reviewed-device", State: "approved"}
	if _, err := s.SetStorageDelegation(ctx, n.id, req); err == nil {
		t.Fatal("private node delegated")
	}
	_, err := s.db.Exec(`UPDATE fugue_runtimes SET pool_mode='internal-shared' WHERE id='owned'`)
	mustNoErr(t, err)
	check(false)
	req.Device.FS = "another"
	if _, err = s.SetStorageDelegation(ctx, n.id, req); err == nil {
		t.Fatal("replaced an enrolled device")
	}
	req.Device = n.part.Device
	receipt := testkit.Must(s.SetStorageDelegation(ctx, n.id, req))(t)
	if receipt.Revision != 1 || receipt.Digest != sc.Digest(req.Device) {
		t.Fatal(receipt)
	}
	check(true)
	n.report(t)
	if n.part.Device.Root != nil {
		_, err = s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json='["storage_grant_v2"]' WHERE id=$1`, n.id)
		mustNoErr(t, err)
		check(false)
		_, err = s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json='["storage_grant_v2","root_project_v1"]' WHERE id=$1`, n.id)
		mustNoErr(t, err)
		check(true)
	}
	if err = authorizeStorageCapability(ctx, s.db, n.id, "compute", req.Device.Runtime, sc.AccountTask); err == nil {
		t.Fatal("delegation covered other capabilities")
	}
	bad := n.part
	bad.Device.PVs = []string{"different"}
	bad.Sequence++
	bad.Digest = bad.Checksum()
	if _, err = s.ReportStorageInventory(ctx, n.id, bad); err == nil {
		t.Fatal("device change accepted")
	}
	check(true)
	_, err = s.db.Exec(`UPDATE fugue_runtimes SET pool_mode='dedicated' WHERE id='owned'`)
	mustNoErr(t, err)
	check(false)
	_, err = s.db.Exec(`UPDATE fugue_runtimes SET pool_mode='internal-shared' WHERE id='owned'`)
	mustNoErr(t, err)
	req.State, req.Revision = "revoked", receipt.Revision
	testkit.Must(s.SetStorageDelegation(ctx, n.id, req))(t)
	check(false)
	if _, err = s.SetStorageDelegation(ctx, n.id, req); err == nil {
		t.Fatal("stale consent replayed")
	}
}

func bindOwnedFixture(t *testing.T, s *Store, owner string) {
	t.Helper()
	// Simulate rebinding this machine to an owner runtime. The platform
	// attachment must stop authorizing it before a delegation exists.
	for _, stmt := range []string{
		`UPDATE fugue_node_keys SET tenant_id=$1,scope='tenant-runtime' WHERE id='key-compute'`,
		`INSERT INTO fugue_runtimes(id,tenant_id,name,type,access_mode,status,node_key_id,connection_mode,cluster_node_name,created_at,updated_at)
 VALUES('owned',$1,'owned','managed-owned','private','active','key-compute','cluster','compute',now(),now())`,
		`UPDATE fugue_machines SET tenant_id=$1,scope='tenant-runtime',runtime_id='owned' WHERE id='m-compute'`,
		`UPDATE fugue_node_updaters SET tenant_id=$1,runtime_id='owned' WHERE id='up-compute'`,
	} {
		_, err := s.db.Exec(stmt, owner)
		mustNoErr(t, err)
	}
}
