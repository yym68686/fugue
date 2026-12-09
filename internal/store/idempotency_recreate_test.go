package store

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func TestReserveImportIdempotencyReclaimsDeletedResultOnce(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Example")
	scope := model.IdempotencyScopeAppImportGitHub
	testkit.NoErr(t, testkit.Err2(s.ReserveIdempotencyRecord(scope, tenant.ID, "retry", "same-request")))
	testkit.NoErr(t, testkit.Err(s.CompleteIdempotencyRecord(scope, tenant.ID, "retry", "deleted-app", "deleted-operation")))
	record, fresh, err := s.ReserveIdempotencyRecord(scope, tenant.ID, "retry", "same-request")
	testkit.Requiref(t, !(err != nil || !fresh || record.AppID != "" || record.Status != model.IdempotencyStatusPending), "stale result not reset: %+v fresh=%v err=%v", record, fresh, err)
	if _, fresh, err := s.ReserveIdempotencyRecord(scope, tenant.ID, "retry", "same-request"); err != nil || fresh {
		t.Fatalf("concurrent duplicate acquired reservation: fresh=%v err=%v", fresh, err)
	}
	if _, _, err := s.ReserveIdempotencyRecord(scope, tenant.ID, "retry", "different-request"); err != ErrIdempotencyMismatch {
		t.Fatalf("request mismatch lost: %v", err)
	}
}
