package billingpause

import (
	"context"
	"errors"
	"slices"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func target(tenant, id string) contract.BillingPauseTarget {
	return contract.BillingPauseTarget{TenantID: tenant, BillingWorkloadPause: model.BillingWorkloadPause{ID: id}}
}

func TestBillingPauseSettlementEnrollment(t *testing.T) {
	targets := []contract.BillingPauseTarget{
		target("canary", "app-1"), target("canary", "app-2"),
		target("future-tenant", "app-3"), target("already-held", "app-4"),
	}
	existing := map[string]bool{"app-4": true}
	for _, tc := range []struct {
		name       string
		configured []string
		want       []string
	}{
		{name: "preview"},
		{name: "only canary", configured: []string{" canary ", ""}, want: []string{"canary"}},
		{name: "global", configured: []string{"*"}, want: []string{"canary", "future-tenant"}},
		{name: "mixed list does not widen scope", configured: []string{"canary", "*"}, want: []string{"canary"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			all, selected := tenantPolicy(tc.configured)
			got := settlementTenants(targets, existing, all, selected)
			testkit.Requiref(t, slices.Equal(got, tc.want), "settles %v, want %v", got, tc.want)
		})
	}
}

func TestSweepReconcilesExistingHoldsAndOnlyBeginsWithSettledUnambiguousEvidence(t *testing.T) {
	canary := target("included", "canary-app")
	ambiguous := target("included", "ambiguous-app")
	notSettled := target("included", "charged-app")
	previewOnly := target("other", "preview-app")
	old := target("other", "old-app")
	reconcileErr := errors.New("reconcile failed")
	var calls []string
	var oldCtx context.Context
	err := Sweep(context.Background(), []string{"included"}, SweepPorts{
		ListTenants: func() ([]model.Tenant, error) {
			return []model.Tenant{{ID: "other", Status: "active"}, {ID: "archived", Status: "deleted"}, {ID: "included", Status: "active"}}, nil
		},
		ListHeld: func(context.Context) ([]contract.BillingPauseTarget, error) {
			return []contract.BillingPauseTarget{old}, nil
		},
		Preview: func(_ context.Context, ids []string) ([]contract.BillingPauseTarget, error) {
			testkit.Requiref(t, slices.Equal(ids, []string{"included", "other"}), "preview scope = %v", ids)
			calls = append(calls, "preview")
			return []contract.BillingPauseTarget{canary, ambiguous, notSettled, previewOnly, old}, nil
		},
		Settle: func(_ context.Context, ids []string) ([]contract.BillingPauseTarget, error) {
			testkit.Requiref(t, slices.Equal(ids, []string{"included"}), "settlement scope = %v", ids)
			calls = append(calls, "settle")
			return []contract.BillingPauseTarget{canary, ambiguous}, nil
		},
		Observe: func(_ context.Context, candidate contract.BillingPauseTarget) (Observation, error) {
			calls = append(calls, "observe:"+candidate.ID)
			return Observation{Running: true, Ambiguous: candidate.ID == ambiguous.ID, Nodes: []string{"node"}}, nil
		},
		Begin: func(_ context.Context, candidate contract.BillingPauseTarget, nodes []string) (bool, error) {
			calls = append(calls, "begin:"+candidate.ID)
			testkit.Requiref(t, slices.Equal(nodes, []string{"node"}), "begin evidence = %v", nodes)
			return true, nil
		},
		Reconcile: func(ctx context.Context, held contract.BillingPauseTarget) error {
			calls = append(calls, "reconcile:"+held.ID)
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("reconciliation must be bounded")
			}
			if held.ID == old.ID {
				oldCtx = ctx
				return reconcileErr
			}
			return nil
		},
		Logf: t.Logf,
	})
	testkit.Requiref(t, errors.Is(err, reconcileErr), "expected original reconciliation error, got %v", err)
	testkit.Require(t, !(oldCtx == nil || oldCtx.Err() != context.Canceled), "reconciliation context was not canceled")
	want := []string{"preview", "settle", "observe:canary-app", "begin:canary-app", "observe:ambiguous-app",
		"observe:ambiguous-app", "observe:charged-app", "observe:preview-app", "reconcile:old-app", "reconcile:canary-app"}
	testkit.Requiref(t, slices.Equal(calls, want), "sweep calls = %v, want %v", calls, want)
}
