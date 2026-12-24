package store

import (
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestLegacyImageRetirement(t *testing.T) {
	ctx := t.Context()
	s := newStoreTestDatabase(t, "")
	n, tenant, original, protected := occupiedSharedRoot(t, s)
	pool := n.pool.ID
	toggle := func(enabled bool) {
		t.Helper()
		policy := testkit.Must(s.ReviewStoragePolicy(ctx, n.part.Device.Runtime, nil))(t).Current
		policy.AllowLegacyAdoption = enabled
		q := sc.PolicyUpdate{Policy: policy, Preview: true}
		q.Digest = testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &q))(t).Digest
		q.Preview = false
		testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &q))(t)
	}
	toggle(true)
	copyVolume := func(name, handle string) {
		t.Helper()
		app, src := stoppedLegacy(t, tenant, n, name)
		src.Handle, src.PVName = handle, handle
		v := testkit.Must(s.PreviewStorageAdoption(ctx, app, src, pool, 16<<20))(t)
		if !v.Executable {
			t.Fatal(v.Blockers)
		}
		review := reviewedAdoption(v)
		op := testkit.Must(s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: app.ID, TenantID: app.TenantID}, sc.Request{Adoption: &review}, v.Hash, "storage-adoption:"+app.ID, name, name))(t)
		op = queuetest.MustStart(t, s.OperationQueue(), op)
		base := testkit.Must(s.GetApp(app.ID))(t)
		next := base
		next.Spec = op.DesiredSpec.DeepCopy()
		target := testkit.Must(s.AppStoragePool(ctx, next))(t).Bindings[0]
		target = testkit.Must(s.RecordStorageClaim(ctx, app.TenantID, target, "", ""))(t)
		target = testkit.Must(s.RecordStorageClaim(ctx, app.TenantID, target, "new-"+name, ""))(t)
		// WFFC only issues a grant after the controller pins the bound PV.
		if _, err := s.RecordStorageClaim(ctx, app.TenantID, target, target.PVC, "pv-new-"+name); err == nil {
			t.Fatal("writer admitted before quota readback")
		}
		n.execute(t, target, 4096, true)
		n.reportRoot(t)
		target = testkit.Must(s.RecordStorageClaim(ctx, app.TenantID, target, "new-"+name, "pv-new-"+name))(t)
		proof := StorageCutover{Legacy: &src, Target: target, CopySHA256: sc.Digest(name)}
		mustNoErr(t, s.RecordAdoptionCopy(ctx, op, sc.CopyReceipt{PodUID: "helper", PVC: target.PVC, PV: target.PV, Finished: storageFixtureTime(t, s), Digest: proof.CopySHA256}))
		n.reportRoot(t)
		testkit.Must(s.CompleteStorageCapacity(op, base, proof))(t)
	}
	const one = "pvc-11111111-0000-0000-0000-000000000001"
	const two = "pvc-22222222-0000-0000-0000-000000000002"
	copyVolume("first", one)
	copyVolume("second", two)
	toggle(false)
	u := n.part.Snapshot.Root
	u.Growth = 0
	archive := &sc.LegacyArchive{State: "archived", Handles: []string{one}, Allocated: 123 * 4096}
	u.Archive = archive
	n.reportRoot(t)
	if _, err := s.LegacyRetirement(ctx, pool); err == nil {
		t.Fatal("partial archive accepted")
	}
	archive.Handles = append(archive.Handles, two)
	n.reportRoot(t)
	status := func() sc.LegacyRetirement { t.Helper(); return testkit.Must(s.LegacyRetirement(ctx, pool))(t) }
	a := status()
	if a.Phase != "archived" || len(a.Plan.Volumes) != 2 || a.Plan.Allocated != 123*4096 {
		t.Fatal(a)
	}
	req := sc.RetirementRequest{Action: "detach", Boot: "11111111-0000-0000-0000-000000000003", Digest: strings.Repeat("a", 64)}
	advance := func() error { return s.AdvanceLegacyRetirement(ctx, pool, req) }
	if advance() == nil {
		t.Fatal("accepted unreviewed identity")
	}
	req.Digest = a.Digest
	mustNoErr(t, advance())
	mustNoErr(t, advance())
	b := status()
	if b.Digest != a.Digest || b.Phase != "detaching" || b.Pool.Snapshot != nil || b.Pool.State != "verifying" || b.Pool.Device.Root.Image != 0 || b.Pool.Domain != a.Pool.Domain {
		t.Fatal(b)
	}
	task := RetirementPayload(b, req)
	check := func() error { return s.CheckRootStorageTask(ctx, n.id, task) }
	mustNoErr(t, check())
	req.Action = "retire"
	if advance() == nil {
		t.Fatal("removal without new inventory")
	}
	n.part.Device = b.Pool.Device
	archive.Plan, archive.State = a.Digest, "detached"
	n.reportRoot(t)
	if check() == nil {
		t.Fatal("detach replay after the fingerprint changed")
	}
	c := status()
	req.Action = "settle"
	if advance() == nil {
		t.Fatal("released without physical evidence")
	}
	req.Action = "retire"
	task = RetirementPayload(c, req)
	if check() == nil {
		t.Fatal("generic task could bypass retirement approval")
	}
	mustNoErr(t, advance())
	mustNoErr(t, check())
	var command rootStorageChange
	mustNoErr(t, json.Unmarshal([]byte(task["policy_json"]), &command))
	command.Handles = command.Handles[:1]
	raw, _ := json.Marshal(command)
	task["policy_json"] = string(raw)
	if check() == nil {
		t.Fatal("partial deletion accepted")
	}
	before := testkit.Must(s.TenantStorageCapacity(ctx, tenant.policy.Tenant))(t).Budget.Authorized
	archive.State, archive.Before, archive.After = "retired", n.part.Snapshot.Free, n.part.Snapshot.Free+archive.Allocated
	n.part.Snapshot.Free = archive.After
	n.reportRoot(t)
	d := status()
	if d.Phase != "retired" || d.Pool.RootBudgetCeiling()-c.Pool.RootBudgetCeiling() != archive.Allocated {
		t.Fatal("image counted twice or measured incorrectly")
	}
	if _, err := s.ConfigureStorageNodePool(ctx, pool, sc.PoolUpdate{Revision: d.Pool.Revision, State: "ready", Fingerprint: d.Pool.Fingerprint, Limits: d.Pool.Limits, Evidence: "early"}); err == nil {
		t.Fatal("premature reopening")
	}
	req.Action = "settle"
	mustNoErr(t, advance())
	mustNoErr(t, advance())
	n.transition(t, "ready")
	after := testkit.Must(s.TenantStorageCapacity(ctx, tenant.policy.Tenant))(t).Budget.Authorized
	if status().Phase != "released" || before-after != 2*storageGiB || n.pool.GrantRoom(0, 0) != a.Pool.GrantRoom(0, 0) || nodeActive(t, s, original).PVC != protected.PVC {
		t.Fatalf("release changed grants or retained quota holds: %d -> %d", before, after)
	}
	testkit.Must(tenant.create("after", "", ""))(t)
}
