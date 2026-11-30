package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"fugue/internal/appmanageddb"
	"fugue/internal/model"
	"fugue/internal/storagerecovery"
)

var ErrAppDatabaseRecoveryConflict = errors.New("a conflicting app operation is active")

// RequestAppDatabaseRecovery resolves the desired state and any active retry
// while holding the same app lock used to insert operations.
func (s *Store) RequestAppDatabaseRecovery(tenantID, appID, actorType, actorID string, request appmanageddb.RecoveryRequest) (model.Operation, appmanageddb.RecoveryPlan, bool, error) {
	op, outcome, err := s.createOperationWithPolicy(model.Operation{
		TenantID: tenantID, AppID: appID, Type: storagerecovery.OperationType,
		RequestedByType: actorType, RequestedByID: actorID,
	}, operationCreatePolicy{AppDatabaseRecovery: &request})
	return op, outcome.AppDatabaseRecoveryPlan, outcome.ReusedExistingOperation, err
}

// RequestAppDatabaseLocalization derives the operation from the app snapshot
// locked by the operation transaction.
func (s *Store) RequestAppDatabaseLocalization(tenantID, appID, actorType, actorID string, request appmanageddb.LocalizationRequest) (model.Operation, error) {
	op, _, err := s.createOperationWithPolicy(model.Operation{
		TenantID: tenantID, AppID: appID, Type: model.OperationTypeDatabaseLocalize,
		RequestedByType: actorType, RequestedByID: actorID,
	}, operationCreatePolicy{AppDatabaseLocalization: &request})
	return op, err
}

func (s *Store) pgPrepareAppDatabaseRecovery(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation, request appmanageddb.RecoveryRequest) (appmanageddb.RecoveryPlan, model.Operation, error) {
	desired, plan, err := appmanageddb.PrepareRecovery(app, OwnedManagedPostgresSpec(app), request)
	if err != nil {
		return appmanageddb.RecoveryPlan{}, model.Operation{}, err
	}
	op.TargetRuntimeID = plan.TargetRuntimeID
	op.DesiredSpec = &desired

	var operationID string
	var activeCount int
	err = tx.QueryRowContext(ctx, `
SELECT COALESCE(min(id), ''), count(*)
FROM (SELECT id FROM fugue_operations WHERE app_id = $1 AND status IN ($2, $3) LIMIT 2) AS active`,
		app.ID, model.OperationStatusPending, model.OperationStatusRunning).Scan(&operationID, &activeCount)
	if err != nil {
		return plan, model.Operation{}, fmt.Errorf("read active app recovery operations: %w", err)
	}
	if activeCount == 0 {
		return plan, model.Operation{}, nil
	}
	if activeCount > 1 {
		return plan, model.Operation{}, ErrAppDatabaseRecoveryConflict
	}
	existing, err := s.pgGetOperationTx(ctx, tx, operationID, false)
	if err != nil {
		return plan, model.Operation{}, mapDBErr(err)
	}
	if existing.Type != op.Type || existing.ServiceID != op.ServiceID || existing.TargetRuntimeID != plan.TargetRuntimeID ||
		existing.DesiredSpec == nil || existing.DesiredSpec.Postgres == nil ||
		existing.DesiredSpec.Postgres.PrimaryNodeName != desired.Postgres.PrimaryNodeName {
		return plan, model.Operation{}, ErrAppDatabaseRecoveryConflict
	}
	return plan, existing, nil
}
