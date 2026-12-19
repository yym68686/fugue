package store

import (
	"context"
	"errors"
	"testing"
	"time"

	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"
)

func TestAccountStorageAdmissionBeforeCommit(t *testing.T) {
	n, f := accountFixture(t)
	s, ctx := n.s, t.Context()
	r, q := f.accountRequest(t, 60)
	blocked := sc.AccountUnavailable("test cluster refused the volume")
	verify := func(context.Context, sc.AccountChange) error { return blocked }
	check := r
	preview := true
	check.Preview = &preview
	check.Digest, check.Expires, check.TargetTotal = "", time.Time{}, 0
	review := testkit.Must(s.ChangeAccountStorage(ctx, check, "", "", verify))(t)
	if review.Executable || review.Blocker == nil || review.Digest != "" {
		t.Fatal("failed probe produced an executable quote")
	}
	if _, err := s.ChangeAccountStorage(ctx, r, "key", `"`+q.Digest+`"`, verify); !errors.Is(err, blocked) {
		t.Fatal(err)
	}
	if a := testkit.Must(s.TenantStorageCapacity(ctx, r.Tenant))(t); a.Account != nil || a.Budget.Authorized != 0 {
		t.Fatal("failed confirmation reserved capacity")
	}
	// Change the policy during the external check. This would deadlock if the
	// admission callback ran while holding a conflicting lock.
	_, err := s.ChangeAccountStorage(ctx, r, "key", `"`+q.Digest+`"`, func(context.Context, sc.AccountChange) error {
		n.policy(t, "disabled", 256<<20)
		return nil
	})
	if err == nil {
		t.Fatal("used an outdated quote after policy changed")
	}
	if a := testkit.Must(s.AccountStorageCapacity(ctx, r.Tenant))(t); a.Change != "" {
		t.Fatal("stale quote accepted")
	}
}

func TestAccountStorageBillingPeriod(t *testing.T) {
	n, f := accountFixture(t)
	s, ctx, tenant := n.s, t.Context(), f.policy.Tenant
	_, order := f.purchase(t, 60)
	charge := func(hours int64, expected int64) {
		t.Helper()
		tx := testkit.Must(s.db.BeginTx(ctx, nil))(t)
		defer tx.Rollback()
		initial := testkit.Must(s.pgGetTenantBillingRecordTx(ctx, tx, tenant, true))(t)
		end := initial.LastAccruedAt.Add(time.Duration(hours) * time.Hour)
		for i := 0; i < 2; i++ {
			rec, _, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenant, end)
			mustNoErr(t, err)
			if spent := initial.BalanceMicroCents - rec.BalanceMicroCents; spent != expected {
				t.Fatalf("accrual %d hours, got %d want %d", hours, spent, expected)
			}
		}
	}
	charge(1, 0)
	a := testkit.Must(s.TenantStorageCapacity(ctx, tenant))(t)
	if a.Account == nil || a.Account.Held != 60*storageGiB || a.Account.Node == "" || a.Legacy != 0 {
		t.Fatal("unexplained hold")
	}
	n.deliver(t, 0)
	charge(1, order.Hourly)
	charge(730, order.Monthly)
	n.policy(t, "disabled", 256<<20)
	view := testkit.Must(s.AccountStorageCapacity(ctx, tenant))(t)
	if view.CanJoin || view.Capacity != 60*storageGiB || view.Used == nil {
		t.Fatal("disabling purchases changed the contract")
	}
	charge(1, order.Hourly)
	if _, err := f.createMember("disabled"); err == nil {
		t.Fatal("admitted writer while disabled")
	}
}

func TestAccountStorageLateUsage(t *testing.T) {
	n, f := accountFixture(t)
	s, ctx, tenant := n.s, t.Context(), f.policy.Tenant
	f.purchase(t, 60)
	n.deliver(t, 12*storageGiB)
	port := s.ImageStorageBilling(tenant)
	mustNoErr(t, port.CommitStorage(20))
	a := testkit.Must(s.TenantStorageCapacity(ctx, tenant))(t)
	if a.Account == nil || a.Account.Blocker == nil || a.Account.Blocker.Code != "storage_account_overcommitted" || a.Budget.Authorized != 80*storageGiB || a.Budget.Available != 0 ||
		a.Account.Capacity.Capacity != 60*storageGiB || *a.Account.Capacity.Remaining != 48*storageGiB || a.Account.Capacity.CanJoin {
		t.Fatalf("overage hidden or quota reduced: %+v %+v", a.Budget, a.Account)
	}
	if _, err := f.createMember("blocked"); err == nil {
		t.Fatal("new admission despite overrun")
	}
	if _, quote := f.accountRequest(t, 100); quote.Executable || quote.Other != 20*storageGiB || quote.MinimumTotal != 120 {
		t.Fatal("unbounded mirror spending was permitted")
	}
	mustNoErr(t, port.CommitStorage(0))
	if c := testkit.Must(s.AccountStorageCapacity(ctx, tenant))(t); !c.CanJoin {
		t.Fatal("writer still blocked after reconciliation")
	}
}
