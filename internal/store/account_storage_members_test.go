package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func (f *capacityFixture) createMember(name string) (model.App, error) {
	spec := model.AppSpec{RuntimeID: f.policy.Runtime, Image: "registry.example/test:1", Replicas: 1,
		PersistentStorage: &model.AppPersistentStorageSpec{CapacityScope: model.StorageScopeAccount, Mode: model.AppPersistentStorageModeMovableRWO, Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}
	return f.s.CreateApp(f.policy.Tenant, f.project.ID, name, "", spec)
}

func (n *storageNodeFixture) mountMember(t *testing.T, app model.App, pvc string) sc.Binding {
	t.Helper()
	ctx := t.Context()
	b := n.claim(t, app, pvc)
	if b.Project <= 0 || b.Placement.Quota == "" || b.Limit != 0 || b.Authorized() != 0 || b.Class() != sc.AccountClass {
		t.Fatalf("individual grant: %+v", b)
	}
	task := n.claimAccountCommand(t, "member")
	if task.Payload["target_bytes"] != "" || task.Payload["volume_id"] != b.ID || task.Payload["pvc_uid"] != pvc || task.Payload["quota_id"] != b.Placement.Quota {
		t.Fatal("wrong member task")
	}
	_ = testkit.Must(n.s.UpdateStorageGrantTask(ctx, n.id, task.ID, model.NodeUpdateTaskStatusCompleted))(t)
	if _, err := n.s.RecordStorageClaim(ctx, app.TenantID, b, pvc, "pv-"+pvc); err == nil {
		t.Fatal("task completion without readback created a writer")
	}
	n.part.Members = append(n.part.Members, sc.AccountMember{Quota: b.Placement.Quota, Project: b.Project, Volume: b.ID, Generation: b.Generation, PVC: pvc, Backend: "backend-" + pvc})
	n.report(t)
	if _, err := n.s.RecordStorageClaim(ctx, app.TenantID, b, pvc, "other-pv"); err == nil {
		t.Fatal("accepted replaced PV")
	}
	return testkit.Must(n.s.RecordStorageClaim(ctx, app.TenantID, b, pvc, "pv-"+pvc))(t)
}

func TestAccountStorageMembers(t *testing.T) {
	n, f := accountFixture(t)
	ctx, s, tenant := t.Context(), n.s, f.policy.Tenant
	if _, err := f.createMember("no-purchase"); err == nil {
		t.Fatal("implicit purchase")
	}
	f.purchase(t, 60)
	if _, err := f.createMember("during-purchase"); err == nil {
		t.Fatal("writer before delivery")
	}
	n.deliver(t, 0)
	a := testkit.Must(f.createMember("alpha"))(t)
	b := testkit.Must(f.createMember("beta"))(t)
	first := n.mountMember(t, a, "first")
	second := n.mountMember(t, b, "second")
	mounted := []model.App{a, b, a}
	mounted[2].TenantID = "unrelated"
	mustNoErr(t, s.PopulateAccountMounts(ctx, mounted))
	if mounted[0].StorageSummary.State != "bound" || mounted[1].StorageSummary.State != "bound" || mounted[2].StorageSummary.State != "unavailable" {
		t.Fatalf("incorrect per-service mount facts %+v %+v %+v", mounted[0].StorageSummary, mounted[1].StorageSummary, mounted[2].StorageSummary)
	}
	if first.PVC == second.PVC || first.Claim == second.Claim || first.Backend == second.Backend || first.ID == second.ID || first.Project != second.Project || first.Placement.Quota != second.Placement.Quota {
		t.Fatal("volume identities collided or project was duplicated")
	}
	if err := s.AssignStorage(ctx, b, second, "foreign", "uid-foreign"); err == nil {
		t.Fatal("moved member")
	}
	var blocker *sc.Blocker
	if _, err := s.StorageCapacity(ctx, b, sc.Request{}); !errors.As(err, &blocker) || blocker.Code != "storage_capacity_account_scoped" {
		t.Fatal("missing legacy guard")
	}
	n.part.Accounts[0].Used = 60 * storageGiB
	n.report(t)
	if _, err := f.createMember("full"); err == nil {
		t.Fatal("new mount at hard limit")
	}
	a = stopStorageOwner(t, s, a)
	n.report(t)
	if c := testkit.Must(s.AccountStorageCapacity(ctx, tenant))(t); c.State != "full" || c.Remaining == nil || *c.Remaining != 0 {
		t.Fatal(c)
	}
	f.purchase(t, 100)
	n.deliver(t, 60*storageGiB)
	if cur := nodeActive(t, s, b); cur.PVC != second.PVC || cur.Backend != second.Backend || cur.Project != second.Project {
		t.Fatal("growth recreated a volume")
	}
	for _, app := range []model.App{a, b} {
		op := testkit.Must(s.CreateOperation(model.Operation{Type: model.OperationTypeDelete, TenantID: tenant, AppID: app.ID}))(t)
		op = queuetest.MustStart(t, s.OperationQueue(), op)
		_ = testkit.Must(s.CompleteManagedOperationGuarded(op, nil, "", "deleted", nil, nil, nil))(t)
		n.report(t)
		ledger := testkit.Must(s.TenantStorageCapacity(ctx, tenant))(t)
		if ledger.Account == nil || len(ledger.Account.Members) != 2 || ledger.Budget.Authorized != 100*storageGiB || *ledger.Budget.Used != 60*storageGiB {
			t.Fatalf("unexpected retained charge %+v", ledger)
		}
	}
	if summary := testkit.Must(s.GetTenantBillingSummary(tenant))(t); summary.ManagedCommitted.StorageGibibytes != 100 || summary.HourlyRateMicroCents <= 0 {
		t.Fatal("deleting last member cancelled subscription")
	}
}
