package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPaymentReferenceCreditsExactlyOnce(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "settlement fixture")
	another := mustCreateTenant(t, s, "other settlement fixture")
	before, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{})
	mustNoErr(t, err)
	for i := 0; i < 2; i++ {
		summary, err := s.SettleTenantBilling(tenant.ID, 200, "fixture", "provider:order-1")
		testkit.Requiref(t, !(err != nil || summary.BalanceMicroCents != before.BalanceMicroCents+200*microCentsPerCent), "delivery %d: balance %d, error %v", i, summary.BalanceMicroCents, err)
	}
	for _, tc := range []struct {
		id    string
		cents int64
	}{{tenant.ID, 300}, {another.ID, 200}} {
		if _, err := s.SettleTenantBilling(tc.id, tc.cents, "fixture", "provider:order-1"); !errors.Is(err, ErrConflict) {
			t.Fatalf("conflicting settlement accepted: %v", err)
		}
	}
}
