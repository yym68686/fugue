package store

import (
	"context"
	"database/sql"

	"fugue/internal/model"
	"fugue/internal/pgimage"
)

func (s *Store) prepareDatabaseMaintenanceTx(ctx context.Context, tx *sql.Tx, app *model.App, op *model.Operation) (model.Operation, error) {
	lifecycle := op.Type == model.OperationTypeDatabaseSuspend || op.Type == model.OperationTypeDatabaseResume
	if lifecycle {
		if err := s.pgValidateManagedPostgresLifecycleTargetTx(ctx, tx, app, op.ServiceID); err != nil {
			return model.Operation{}, err
		}
		if err := prepareManagedPostgresLifecycleOperation(*app, op, op.Type == model.OperationTypeDatabaseSuspend); err != nil {
			return model.Operation{}, err
		}
	} else {
		if _, err := s.pgValidateManagedPostgresResizeTargetTx(ctx, tx, app, op.ServiceID); err != nil {
			return model.Operation{}, err
		}

		var err error
		switch op.Type {
		case model.OperationTypeDatabaseSourceRetire:
			err = preparePostgresSourceRetirement(*app, op)
		case model.OperationTypeDatabaseReplicaRetire:
			err = preparePostgresReplicaRetirement(*app, op)
		case pgimage.OperationType:
			err = preparePostgresImageMigration(*app, op)
		case model.OperationTypeDatabaseResize:
			err = prepareManagedPostgresResizeOperation(*app, op)
		default:
			return model.Operation{}, ErrInvalidInput
		}
		if err != nil {
			return model.Operation{}, err
		}
	}
	active, err := s.pgActiveOperationsForLifecycleTargetTx(ctx, tx, app.ID, op.ServiceID)
	if err != nil {
		return model.Operation{}, err
	}

	if len(active) > 0 {
		if len(active) == 1 && databaseMaintenanceRetryMatches(active[0], *op) {
			return active[0], nil
		}
		return model.Operation{}, ErrConflict
	}
	// Resume is allowed to unblock an existing database job. Suspend also
	// requires that the app has stopped. Only mutations conflict with restores.
	if op.Type == model.OperationTypeDatabaseResume {
		return model.Operation{}, nil
	}
	if op.Type == model.OperationTypeDatabaseSuspend && appHasDesiredOrCurrentReplicas(*app) {
		return model.Operation{}, ErrConflict
	}
	if err := s.validateDatabaseJobsTx(ctx, tx, *app, *op); err != nil {
		return model.Operation{}, err
	}
	return model.Operation{}, nil
}

func databaseMaintenanceRetryMatches(active, requested model.Operation) bool {
	switch requested.Type {
	case model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume:
		return managedPostgresLifecycleRetryMatches(active, requested)
	case model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire:
		return sourceRetirementRetryMatches(active, requested)
	case pgimage.OperationType:
		return postgresImageMigrationRetryMatches(active, requested)
	case model.OperationTypeDatabaseResize:
		return managedPostgresResizeRetryMatches(active, requested)
	}
	return false
}

func (s *Store) validateDatabaseJobsTx(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation) error {
	activeBackup, err := s.pgHasActiveAppDatabaseBackupRunForManagedPostgresTx(ctx, tx, app, op.ServiceID)
	if err != nil {
		return err
	}
	if activeBackup {
		return ErrManagedPostgresBackupInProgressConflict
	}
	activeImport, err := s.pgHasActiveAppDatabaseImportJobForManagedPostgresTx(ctx, tx, app, op.ServiceID)
	if err != nil {
		return err
	}
	if activeImport {
		return ErrManagedPostgresImportInProgressConflict
	}

	if op.Type == model.OperationTypeDatabaseSuspend {
		return nil
	}
	activeRestore, err := s.pgHasActiveAppDatabaseRestoreRunForManagedPostgresTx(ctx, tx, app)
	if err != nil {
		return err
	}
	if activeRestore {
		return ErrManagedPostgresRestoreInProgressConflict
	}
	return nil
}
