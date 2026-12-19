package store

import (
	"context"
	"strconv"
	"testing"
	"time"

	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func testAccountPlacement(_ context.Context, c sc.AccountChange) error {
	if c.Node == "" || c.NodeUID == "" {
		return sc.RevisionChanged()
	}
	return nil
}

func accountFixture(t *testing.T) (*storageNodeFixture, *capacityFixture) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	f := nodeTenant(t, s, "workspace", 60)
	n := makeNodeFixture(t, s, "accounts", true)
	n.policy(t, "default", 256<<20)
	return n, f
}

func (f *capacityFixture) accountRequest(t *testing.T, gib int64) (sc.AccountRequest, sc.AccountChange) {
	t.Helper()
	preview := true
	r := sc.AccountRequest{Preview: &preview, Tenant: f.policy.Tenant, Runtime: f.policy.Runtime, Capacity: gib, AllowIncrease: true}
	c := testkit.Must(f.s.ChangeAccountStorage(t.Context(), r, "", "", testAccountPlacement))(t)
	preview = false
	r.TargetTotal = c.TargetTotal
	r.Node = c.Node
	r.Digest = c.Digest
	r.Expires = c.Expires
	return r, c
}
func (f *capacityFixture) purchase(t *testing.T, gib int64) (sc.AccountRequest, sc.AccountChange) {
	t.Helper()
	r, c := f.accountRequest(t, gib)
	if !c.Executable || c.Blocker != nil {
		t.Fatalf("unexpected admission blocker %v", c.Blocker)
	}
	order := testkit.Must(f.s.ChangeAccountStorage(t.Context(), r, c.Digest, `"`+r.Digest+`"`, testAccountPlacement))(t)
	return r, order
}
func (n *storageNodeFixture) claimAccountCommand(t *testing.T, kind string) model.NodeUpdateTask {
	t.Helper()
	ctx := t.Context()
	list := testkit.Must(n.s.PendingAccountStorage(ctx, n.id, 10))(t)
	if len(list) != 1 || list[0].Type != sc.AccountTask {
		t.Fatalf("pending commands: %+v", list)
	}
	if stale := testkit.Must(n.s.PendingStorageGrants(ctx, n.id, 10))(t); len(stale) != 0 {
		t.Fatal("account command visible to v2")
	}
	task := testkit.Must(n.s.UpdateStorageGrantTask(ctx, n.id, list[0].ID, model.NodeUpdateTaskStatusRunning))(t)
	if task.Payload["task_kind"] != kind {
		t.Fatalf("wrong command: %v", task)
	}
	return task
}
func (n *storageNodeFixture) deliver(t *testing.T, used int64) {
	t.Helper()
	task := n.claimAccountCommand(t, "quota")
	m := task.Payload
	number := func(field string) int64 { return testkit.Must(strconv.ParseInt(m[field], 10, 64))(t) }
	o := sc.AccountObservation{ID: m["quota_id"], Project: number("project_id"), Limit: number("target_bytes"), Revision: number("revision"), Inodes: number("inode_limit"), Used: used}
	replaced := false
	for i, prior := range n.part.Accounts {
		if prior.ID == o.ID {
			if o.Revision != prior.Revision+1 || o.Project != prior.Project || number("confirmed_bytes") != prior.Limit {
				t.Fatal("growth lost quota identity")
			}
			n.part.Accounts[i] = o
			replaced = true
		}
	}
	if !replaced {
		n.part.Accounts = append(n.part.Accounts, o)
	}
	// Intentionally lose the completion reply. Only a covering observation settles.
	n.report(t)
}
func TestAccountStoragePurchaseReplayAndGrow(t *testing.T) {
	n, f := accountFixture(t)
	s, tenant, ctx := n.s, f.policy.Tenant, t.Context()
	capacity := func() sc.AccountCapacity { return testkit.Must(s.AccountStorageCapacity(ctx, tenant))(t) }
	summary := func() model.TenantBillingSummary { return testkit.Must(s.GetTenantBillingSummary(tenant))(t) }
	_, quote := f.accountRequest(t, 60)
	if !quote.Activates || quote.Hourly <= 0 || quote.Monthly <= quote.Hourly || quote.TargetTotal != 60 || capacity().State != "unconfigured" || summary().HourlyRateMicroCents != 0 {
		t.Fatalf("preview side effects or wrong price: %+v", quote)
	}
	r, order := f.purchase(t, 60)
	if order.State != "pending" || capacity().Capacity != 0 || summary().HourlyRateMicroCents != 0 || summary().ManagedAvailable.StorageGibibytes != 0 {
		t.Fatal("pending capacity was spent or billed")
	}
	n.deliver(t, 42*storageGiB)
	c := capacity()
	if c.State != "ready" || !c.Default || !c.CanJoin || c.Remaining == nil || *c.Remaining != 18*storageGiB || c.Capacity != 60*storageGiB || c.Pending != nil || summary().HourlyRateMicroCents != quote.Hourly {
		t.Fatalf("delivery: %+v, billing %v", c, summary().HourlyRateMicroCents)
	}
	replay := testkit.Must(s.ChangeAccountStorage(ctx, r, order.Digest, `"`+r.Digest+`"`, func(context.Context, sc.AccountChange) error {
		t.Fatal("replay contacted cluster")
		return sc.RevisionChanged()
	}))(t)
	if replay.ID != order.ID || replay.State != "completed" {
		t.Fatal("lost receipt charged again")
	}
	r.Capacity = 61
	if _, err := s.ChangeAccountStorage(ctx, r, order.Digest, `"`+r.Digest+`"`, testAccountPlacement); err == nil {
		t.Fatal("key reused")
	}
	_, grow := f.purchase(t, 100)
	if grow.Activates || grow.Hourly <= 0 || capacity().Capacity != 60*storageGiB || *capacity().Pending != 100*storageGiB || summary().ManagedCap.StorageGibibytes != 60 {
		t.Fatal("growth charged early")
	}
	n.deliver(t, 60*storageGiB)
	n.report(t)
	if c = capacity(); c.Revision != 2 || *c.Remaining != 40*storageGiB || summary().HourlyRateMicroCents != quote.Hourly+grow.Hourly || summary().ManagedCommitted.StorageGibibytes != 100 {
		t.Fatalf("growth: %+v", c)
	}
	ledger := testkit.Must(s.TenantStorageCapacity(ctx, tenant))(t)
	if ledger.Legacy != 0 || ledger.Account == nil || *ledger.Budget.Used != 60*storageGiB || ledger.Budget.Authorized != 100*storageGiB {
		t.Fatalf("account charged twice: %+v", ledger)
	}
	var events int
	mustNoErr(t, s.db.QueryRow("SELECT count(*) FROM fugue_billing_events WHERE tenant_id=$1 AND metadata_json->>'storage_change_id'=$2", tenant, grow.ID).Scan(&events))
	if events != 1 {
		t.Fatalf("growth charged %d times", events)
	}
	if _, err := s.UpdateTenantBilling(tenant, model.BillingResourceSpec{StorageGibibytes: 99}); err == nil {
		t.Fatal("lowered total below quota")
	}
	if _, err := s.GetAccountStorageChange(ctx, "foreign", order.ID); err == nil {
		t.Fatal("foreign receipt disclosed")
	}
}
func TestAccountStoragePhysicalAndFileBudgets(t *testing.T) {
	n, f := accountFixture(t)
	f.purchase(t, 60)
	n.deliver(t, 0)
	g := nodeTenant(t, n.s, "second", 100)
	g.purchase(t, 100)
	h := nodeTenant(t, n.s, "third", 10)
	if _, c := h.accountRequest(t, 1); c.Executable || c.Blocker == nil || c.Blocker.Code != "storage_account_space_unavailable" {
		t.Fatalf("oversold %v", c.Blocker)
	}
	n.deliver(t, 0)
	n.part.Accounts[0].Files = 10000
	n.report(t)
	if c := testkit.Must(n.s.AccountStorageCapacity(t.Context(), f.policy.Tenant))(t); c.State != "files_full" || c.CanJoin {
		t.Fatalf("inode exhaustion: %+v", c)
	}
}
func TestAccountStorageProrating(t *testing.T) {
	const rate int64 = 87213379
	if elapsedCharge(rate, int64(time.Hour)) != rate || elapsedCharge(rate, int64(720*time.Hour)) != 720*rate {
		t.Fatal("nanosecond multiplication overflowed")
	}
}
