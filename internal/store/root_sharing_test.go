package store

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func (n *storageNodeFixture) reportRoot(t *testing.T) {
	t.Helper()
	u := n.part.Snapshot.Root
	u.Bytes, u.Inodes = 0, 0
	for _, v := range n.part.Snapshot.Volumes {
		u.Bytes += *v.Used
		u.Inodes += *v.InodesUsed
	}
	n.report(t)
}

func (n *storageNodeFixture) deliverRoot(t *testing.T, app model.App, index int) sc.Binding {
	t.Helper()
	pvc := fmt.Sprintf("00000000-0000-0000-0000-%012d", index)
	b := n.claim(t, app, pvc)
	n.execute(t, b, 4096, true)
	n.reportRoot(t)
	return testkit.Must(n.s.RecordStorageClaim(t.Context(), app.TenantID, b, pvc, "pv-"+pvc))(t)
}

func occupiedSharedRoot(t *testing.T, s *Store) (*storageNodeFixture, *capacityFixture, model.App, sc.Binding) {
	t.Helper()
	ctx := t.Context()
	host := mustCreateTenant(t, s, "owner")
	first := nodeTenant(t, s, "pilot", 20)
	next := nodeTenant(t, s, "other", 20)
	n := rootFixture(t, s, "compute")
	bindOwnedFixture(t, s, host.ID)
	_, err := s.db.Exec(`UPDATE fugue_runtimes SET pool_mode='internal-shared' WHERE id='owned'`)
	mustNoErr(t, err)
	consent := StorageDelegation{Tenant: host.ID, Machine: "m-compute", Key: "key-compute", Owner: "owned", Device: n.part.Device, Evidence: "initial", State: "approved"}
	approval := testkit.Must(s.SetStorageDelegation(ctx, n.id, consent))(t)
	policy := sc.Disabled(model.DefaultManagedRuntimeID)
	policy.Stage, policy.Contract = "default", "shared_ceiling"
	policy.RootNodeUID, policy.Capabilities = n.part.Device.NodeUID, []string{sc.RootProject}
	policy.Include = sc.PilotTenants{first.policy.Tenant}
	apply := func() {
		t.Helper()
		change := sc.PolicyUpdate{Policy: policy, Preview: true}
		plan := testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &change))(t)
		if plan.Ready != 1 {
			t.Fatal("default order blocked", plan)
		}
		change.Preview, change.Digest = false, plan.Digest
		policy = testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &change))(t).Current
	}
	apply()
	incumbent := testkit.Must(first.create("original", "1Gi", ""))(t)
	b := n.deliverRoot(t, incumbent, 1)
	old := n.part.Device
	r := *old.Root
	r.Budget = 2 * storageGiB
	r.Sharing = &sc.RootSharing{MaxVolumes: 4, VolumeLimit: 10 * storageGiB, ProtectedProject: b.Project, ProtectedBytes: b.Limit}
	d := old
	d.Root = &r
	d.Capabilities = append(slices.Clone(old.Capabilities), sc.RootShared)
	slices.Sort(d.Capabilities)
	consent.Device, consent.Revision, consent.Evidence = d, approval.Revision, "new-consent"
	reject := func() {
		t.Helper()
		if _, err := s.SetStorageDelegation(ctx, n.id, consent); err == nil {
			t.Fatal("unsafe scope change accepted")
		}
	}
	reject() // still serving new requests
	n.transition(t, "draining")
	reject() // old executor
	_, err = s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json=capabilities_json||'["root_shared_v2"]'::jsonb WHERE id=$1`, n.id)
	mustNoErr(t, err)
	consent.Evidence = " initial "
	reject()
	consent.Evidence = "new-consent"
	r.Reserve -= 4096
	reject()
	r.Reserve += 4096
	r.Sharing.ProtectedProject++
	reject()
	r.Sharing.ProtectedProject--
	r.Sharing.ProtectedBytes -= 4096
	reject()
	r.Sharing.ProtectedBytes += 4096
	// Host space cannot cover the new budget. Existing profile stays attached.
	n.part.Snapshot.Free = 18 * storageGiB
	n.reportRoot(t)
	reject()
	n.part.Snapshot.Free = 22 * storageGiB
	n.reportRoot(t)
	receipt := testkit.Must(s.SetStorageDelegation(ctx, n.id, consent))(t)
	if receipt.Revision != 2 || receipt.Digest != sc.Digest(d) {
		t.Fatal(receipt)
	}
	reject() // stale consent
	p := testkit.Must(s.StorageNodePool(ctx, n.pool.ID))(t)
	if p.State != "verifying" || p.Snapshot != nil || !p.Attached || p.Domain != n.pool.Domain || p.Count != 1 {
		t.Fatal(p)
	}
	if _, err = s.ConfigureStorageNodePool(ctx, p.ID, sc.PoolUpdate{State: "ready", Fingerprint: p.Fingerprint, Revision: p.Revision, Limits: p.Limits, Evidence: "stale"}); err == nil {
		t.Fatal("approved without a fresh scan")
	}
	n.part.Device = d
	n.reportRoot(t)
	n.transition(t, "ready")
	policy.Include, policy.Percent = nil, 100
	policy.Capabilities = append(policy.Capabilities, sc.RootShared)
	apply()

	return n, next, incumbent, b
}

func TestRootSharingOnOccupiedDelegatedWorker(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	n, next, incumbent, b := occupiedSharedRoot(t, s)
	var p sc.NodePool
	var err error
	if _, err = next.create("oversized", "11Gi", ""); err == nil {
		t.Fatal("logical ceiling not enforced")
	}
	var other model.App
	for i := 2; i <= 4; i++ {
		app := testkit.Must(next.create(fmt.Sprintf("default-%d", i), "", ""))(t)
		v := n.deliverRoot(t, app, i)
		if v.Project == b.Project || v.Limit != 10*storageGiB || v.Placement.Source != "runtime_default" || v.Reserved != 0 {
			t.Fatal(v)
		}
		other = app
	}
	for _, app := range []model.App{incumbent, other} {
		p := testkit.Must(s.AppStoragePool(ctx, app))(t)
		active := nodeActive(t, s, app)
		if len(p.Evidence.Volumes) != 1 {
			t.Fatal("exposed another app's volume")
		}
		if _, err := p.VerifyBinding(active, storageFixtureTime(t, s)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = next.create("overflow", "1Gi", ""); err == nil {
		t.Fatal("fifth project admitted")
	}
	// Shared grant exposure includes pending tasks even when no receipt has
	// arrived. Request growth on the protected and shared projects in one scan.
	for i := range n.part.Snapshot.Volumes {
		v := &n.part.Snapshot.Volumes[i]
		*v.Used = v.Limit
	}
	n.reportRoot(t)
	p = testkit.Must(s.StorageNodePool(ctx, n.pool.ID))(t)
	if p.SharedGranted == nil || *p.SharedGranted != storageGiB || p.GrantRoom(0, 0) != 0 {
		t.Fatalf("shared exposure %+v", p.SharedGranted)
	}
	grown := nodeActive(t, s, incumbent)
	if grown.Placement.Target <= b.Placement.Confirmed || grown.PV != b.PV || grown.PVC != b.PVC || grown.Project != b.Project {
		t.Fatal(grown)
	}
	if p.GrantRoom(b.Project, grown.Placement.Target) != storageGiB-grown.Placement.Target {
		t.Fatal("protected growth lost")
	}
	ledger := testkit.Must(s.TenantStorageCapacity(ctx, next.policy.Tenant))(t)
	if len(ledger.Bindings) != 3 || ledger.Budget.Authorized != storageGiB {
		t.Fatalf("shared budget %v", ledger.Budget)
	}
	_, err = s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json=capabilities_json-'root_shared_v2' WHERE id=$1`, n.id)
	mustNoErr(t, err)
	p = testkit.Must(s.StorageNodePool(ctx, n.pool.ID))(t)
	if p.Attached {
		t.Fatal("old guard accepted shared writer")
	}
}

// Both workspaces get a quote before either writer is assigned. The first
// transaction spends the last window even though no PVC or receipt exists.
func TestSharedRootConcurrentAssignments(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	n := unreportedRoot(t, s, "worker")
	d := &n.part.Device
	d.Root.Sharing = &sc.RootSharing{MaxVolumes: 4, VolumeLimit: 10 * storageGiB}
	d.Capabilities = append(d.Capabilities, sc.RootShared)
	slices.Sort(d.Capabilities)
	policy := sc.Disabled(d.Runtime)
	policy.Stage, policy.Contract, policy.Percent = "default", "shared_ceiling", 100
	policy.RootNodeUID, policy.Capabilities = d.NodeUID, []string{sc.RootProject, sc.RootShared}
	d.Root.Budget = policy.Window + sc.BlockUnit
	_, err := s.db.Exec(`UPDATE fugue_node_updaters SET capabilities_json=capabilities_json||'["root_shared_v2"]'::jsonb WHERE id=$1`, n.id)
	mustNoErr(t, err)
	n.enroll(t)
	left := nodeTenant(t, s, "left", 20)
	right := nodeTenant(t, s, "right", 20)
	update := sc.PolicyUpdate{Policy: policy, Preview: true}
	review := testkit.Must(s.ReviewStoragePolicy(ctx, d.Runtime, &update))(t)
	if review.Ready != 1 || review.Eligible < 2 {
		t.Fatal("not ready", review)
	}
	update.Preview, update.Digest = false, review.Digest
	testkit.Must(s.ReviewStoragePolicy(ctx, d.Runtime, &update))(t)
	a := testkit.Must(left.create("alpha", "", ""))(t)
	b := testkit.Must(right.create("beta", "", ""))(t)
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, app := range []model.App{a, b} {
		binding := nodeActive(t, s, app)
		go func() {
			<-start
			results <- s.AssignStorage(ctx, app, binding, d.Node, d.NodeUID)
		}()
	}
	close(start)
	var wins int
	for range 2 {
		if err := <-results; err == nil {
			wins++
		} else {
			var block *sc.Blocker
			if !errors.As(err, &block) || block.Code != "storage_pool_insufficient" || block.Available == nil || *block.Available != 0 {
				t.Fatalf("unexpected assignment failure %v", err)
			}
		}
	}
	p := testkit.Must(s.StorageNodePool(ctx, n.pool.ID))(t)
	if wins != 1 || p.Count != 1 || p.SharedGranted == nil || *p.SharedGranted != d.Root.Budget || p.Logical != 10*storageGiB {
		t.Fatalf("assignment wins %d, pool %+v", wins, p)
	}
	review = testkit.Must(s.ReviewStoragePolicy(ctx, d.Runtime, nil))(t)
	if review.Ready != 0 || len(review.Blockers) == 0 {
		t.Fatal("preview still accepts an order after assignment")
	}
}
