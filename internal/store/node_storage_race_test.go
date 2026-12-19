package store

import (
	"errors"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
	"testing"
)

func TestNodeStorageSameVGAdmission(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	x, y := nodeFixture(t, s, "left"), nodeFixture(t, s, "right")
	x.policy(t, "default", storageGiB)
	// 50 GiB measured minus the 20 GiB safety margin. Both classes
	// would draw from the same 30 GiB, the other node is independent.
	for _, f := range []*storageNodeFixture{x, y} {
		f.part.Snapshot.VGFree = 50 * storageGiB
		f.report(t)
	}
	var apps []model.App
	var bs []sc.Binding
	for _, name := range []string{"one", "two"} {
		f := nodeTenant(t, s, name, 40)
		a := testkit.Must(f.create("db", "20Gi", "20Gi"))(t)
		apps = append(apps, a)
		bs = append(bs, nodeActive(t, s, a))
	}
	start := make(chan struct{})
	type outcome struct {
		i   int
		err error
	}
	results := make(chan outcome, 2)
	for i := range apps {
		go func() {
			<-start
			results <- outcome{i, s.AssignStorage(ctx, apps[i], bs[i], x.pool.Device.Node, x.pool.Device.NodeUID)}
		}()
	}
	close(start)
	win, lose := <-results, <-results
	if win.err != nil {
		win, lose = lose, win
	}
	var block *sc.Blocker
	if win.err != nil || !errors.As(lose.err, &block) || block.Code != "storage_pool_insufficient" || block.Available != nil {
		t.Fatal(win.err, lose.err)
	}
	if p := testkit.Must(s.StorageNodePool(ctx, x.pool.ID))(t); p.Holds != 20*storageGiB {
		t.Fatal("wrong shared VG hold", p.Holds)
	}
	mustNoErr(t, s.AssignStorage(ctx, apps[lose.i], bs[lose.i], y.pool.Device.Node, y.pool.Device.NodeUID))
	x.part.Snapshot.VGFree = 32 * storageGiB
	x.report(t)
	a := apps[win.i]
	b := nodeActive(t, s, a)
	if _, err := s.RecordStorageClaim(ctx, a.TenantID, b, "", ""); !errors.As(err, &block) || block.Code != "storage_pool_insufficient" {
		t.Fatal("external allocation not respected", err)
	}
	if p := testkit.Must(s.StorageNodePool(ctx, y.pool.ID))(t); p.Holds != 20*storageGiB || p.State != "ready" {
		t.Fatal("unrelated VG affected", p.Holds, p.State)
	}
}

func TestNodeStorageFreezeNewVersusExisting(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := t.Context()
	x := nodeFixture(t, s, "freeze")
	x.policy(t, "default", storageGiB)
	f := nodeTenant(t, s, "freeze-tenant", 40)
	a := testkit.Must(f.create("running", "5Gi", ""))(t)
	b := x.materialize(t, a, "freeze-uid")
	spec := a.Spec.DeepCopy()
	spec.Replicas = 0
	spec.PersistentStorage.ClaimName = ""
	cold := testkit.Must(s.CreateApp(f.policy.Tenant, f.project.ID, "idle", "", spec))(t)
	intent := nodeActive(t, s, cold)
	policy := testkit.Must(s.ReviewStoragePolicy(ctx, a.Spec.RuntimeID, nil))(t).Current
	policy.Freeze = true
	u := sc.PolicyUpdate{Preview: true, Policy: policy}
	u.Digest = testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &u))(t).Digest
	u.Preview = false
	_ = testkit.Must(s.ReviewStoragePolicy(ctx, policy.Runtime, &u))(t)
	mustNoErr(t, s.AssignStorage(ctx, a, b, x.pool.Device.Node, x.pool.Device.NodeUID))
	if err := s.AssignStorage(ctx, cold, intent, x.pool.Device.Node, x.pool.Device.NodeUID); err == nil {
		t.Fatal("cold assignment despite freeze")
	}
	if _, err := f.create("another", "1Gi", ""); err == nil {
		t.Fatal("frozen request fell back")
	}
	x.transition(t, "draining")
	if got := testkit.Must(s.StorageCapacity(ctx, a, sc.Request{}))(t); got.Effective.State != "verified" || len(got.Capabilities.Choices) != 0 {
		t.Fatal("drain invalidated existing grant or allows replacement")
	}
	if got := nodeActive(t, s, cold); !got.Placement.IntentOnly || got.Authorized() != 0 {
		t.Fatal("freeze charged cold volume")
	}
}
