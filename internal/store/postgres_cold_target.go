package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"time"

	"fugue/internal/model"
	"fugue/internal/storagerecovery"
)

func PostgresSpecFingerprint(pg model.AppPostgresSpec) string {
	b, _ := json.Marshal(pg)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// CommitColdPostgresTarget changes only the exact service under the running
// recovery operation's exclusive lease. It never overwrites application config.
// An exact repeat after a lost response is idempotent.
func (s *Store) CommitColdPostgresTarget(attempt model.Operation, expected string, next model.AppPostgresSpec) (model.BackingService, error) {
	return s.commitOperationPostgresTarget(attempt, attempt.ServiceID, expected, next, true)
}

// UpdateBoundPostgresForOperation commits one localization or recovery
// step. The caller supplies the service it planned against. A stale worker
// cannot adopt the newest fingerprint by rereading the service before writing.
func (s *Store) UpdateBoundPostgresForOperation(attempt model.Operation, previous model.BackingService, next model.AppPostgresSpec) (model.BackingService, error) {
	if previous.Spec.Postgres == nil || previous.ID == "" || previous.TenantID != attempt.TenantID {
		return model.BackingService{}, ErrConflict
	}
	return s.commitOperationPostgresTarget(attempt, previous.ID, PostgresSpecFingerprint(*previous.Spec.Postgres), next, false)
}

func (s *Store) commitOperationPostgresTarget(attempt model.Operation, serviceID, expected string, next model.AppPostgresSpec, cold bool) (model.BackingService, error) {
	validate := func(op model.Operation, svc model.BackingService) error {
		if op.Type != storagerecovery.OperationType || op.ServiceID != svc.ID || op.TenantID != svc.TenantID || next.ServiceName == "" {
			return ErrConflict
		}
		if cold && (op.TargetRuntimeID != next.RuntimeID || next.EndpointServiceName == "" || op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil || op.DesiredSpec.Postgres.StorageClassName != next.StorageClassName) {
			return ErrConflict
		}
		if !cold && (next.ServiceName != svc.Spec.Postgres.ServiceName || next.EndpointServiceName != svc.Spec.Postgres.EndpointServiceName) {
			return ErrConflict
		}
		if PostgresSpecFingerprint(*svc.Spec.Postgres) == PostgresSpecFingerprint(next) {
			return nil
		}
		if PostgresSpecFingerprint(*svc.Spec.Postgres) != expected || model.PostgresEndpointName(*svc.Spec.Postgres) != model.PostgresEndpointName(next) || next.CredentialSecretName != svc.Spec.Postgres.CredentialSecretName || next.Database != svc.Spec.Postgres.Database || next.User != svc.Spec.Postgres.User || next.Password != svc.Spec.Postgres.Password {
			return ErrConflict
		}
		return nil
	}
	var saved model.BackingService
	return withTxValue(s, 20*time.Second, func(ctx context.Context, tx *sql.Tx) (model.BackingService, error) {
		op, err := s.pgGetOperationTx(ctx, tx, attempt.ID, true)
		if err != nil {
			return saved, mapDBErr(err)
		}
		if err := validateOperationFinalization(op, model.App{}, &operationFinalizationGuard{Operation: attempt}); err != nil {
			return saved, err
		}
		app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
		if err != nil {
			return saved, mapDBErr(err)
		}
		target, err := ManagedPostgresOperationTargetForApp(app, op.ServiceID)
		if err != nil || target == nil || target.ServiceID != serviceID || app.TenantID != op.TenantID {
			return saved, ErrConflict
		}
		svc, err := s.pgGetBackingServiceTx(ctx, tx, serviceID, true)
		if err != nil {
			return saved, mapDBErr(err)
		}
		if isDeletedBackingService(svc) || svc.TenantID != op.TenantID || svc.Spec.Postgres == nil {
			return saved, ErrConflict
		}
		if op.Type == model.OperationTypeDatabaseLocalize && !cold {
			if PostgresSpecFingerprint(*svc.Spec.Postgres) != expected {
				return saved, ErrConflict
			}
			return s.updateBackingServiceSpecTx(ctx, tx, svc, model.BackingServiceSpec{Postgres: &next})
		}
		if err := validate(op, svc); err != nil {
			return saved, err
		}
		svc.Spec.Postgres = model.CloneAppPostgresSpec(&next)
		svc.UpdatedAt = time.Now().UTC()
		if err := s.pgUpdateBackingServiceTx(ctx, tx, svc); err != nil {
			return saved, err
		}
		return svc, nil
	})
}
