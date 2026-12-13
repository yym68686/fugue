package store

import (
	"context"
	"database/sql"
	"strings"

	placement "fugue/internal/manageddbplacement"
	"fugue/internal/model"
	"fugue/internal/storagerecovery"
)

func (s *Store) prepareMigrationTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
	if op.DesiredSpec != nil {

		if err := s.prepareWorkloadSpecTx(ctx, tx, app, op); err != nil {
			return err
		}
		targetRuntimeID = op.DesiredSpec.RuntimeID
	}
	if targetRuntimeID == "" {
		return ErrInvalidInput
	}

	if err := s.requireVisibleOperationTargetTx(ctx, tx, app.TenantID, targetRuntimeID); err != nil {
		return err
	}
	if hasMigrationBlockingPersistentWorkspace(app) && !PermitsStoppedDedicatedPVCMigration(app, op.DesiredSpec) {
		return ErrInvalidInput
	}
	if op.DesiredSpec != nil && appSpecHasMigrationBlockingPersistentWorkspace(*op.DesiredSpec) {
		return ErrInvalidInput
	}
	if appHasManagedPostgresService(app) {
		targetRuntimeType, err := s.pgRuntimeTypeTx(ctx, tx, targetRuntimeID)
		if err != nil {
			return err
		}
		if err := validateFailoverTargetRuntimeType(targetRuntimeType); err != nil {
			return err
		}
	}
	op.TargetRuntimeID = targetRuntimeID
	op.SourceRuntimeID = app.Spec.RuntimeID

	return nil
}

func (s *Store) requireVisibleOperationTargetTx(ctx context.Context, tx *sql.Tx, tenantID, targetRuntimeID string) error {
	visible, err := s.pgRuntimeVisibleToTenantTx(ctx, tx, targetRuntimeID, tenantID)
	if err != nil {
		return err
	}
	if !visible {
		return ErrNotFound
	}

	return nil
}

func (s *Store) validateFailoverRuntimesTx(ctx context.Context, tx *sql.Tx, source, target string) error {
	for _, id := range []string{target, source} {
		runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := validateFailoverTargetRuntimeType(runtimeType); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) prepareFailoverTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	if err := requireIdleAppTx(ctx, tx, app.ID); err != nil {
		return err
	}
	targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
	if targetRuntimeID == "" && app.Spec.Failover != nil {
		targetRuntimeID = strings.TrimSpace(app.Spec.Failover.TargetRuntimeID)
	}
	if targetRuntimeID == "" {
		return ErrInvalidInput
	}

	if err := s.requireVisibleOperationTargetTx(ctx, tx, app.TenantID, targetRuntimeID); err != nil {
		return err
	}
	if err := s.validateFailoverRuntimesTx(ctx, tx, app.Spec.RuntimeID, targetRuntimeID); err != nil {
		return err
	}
	if strings.TrimSpace(app.Spec.RuntimeID) == targetRuntimeID {
		return ErrInvalidInput
	}
	if err := validateFailoverVolumeReplication(app); err != nil {
		return err
	}
	op.SourceRuntimeID = app.Spec.RuntimeID
	op.TargetRuntimeID = targetRuntimeID

	return nil
}

func (s *Store) prepareDatabaseSwitchoverTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	if err := requireIdleAppTx(ctx, tx, app.ID); err != nil {
		return err
	}
	targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
	if targetRuntimeID == "" {
		return ErrInvalidInput
	}

	if err := s.requireVisibleOperationTargetTx(ctx, tx, app.TenantID, targetRuntimeID); err != nil {
		return err
	}
	postgresSpec := ManagedPostgresSpecForOperation(app, op.ServiceID)
	if postgresSpec == nil {
		return ErrInvalidInput
	}
	sourceRuntimeID := strings.TrimSpace(postgresSpec.RuntimeID)
	if sourceRuntimeID == "" {
		sourceRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	if sourceRuntimeID == "" {
		return ErrInvalidInput
	}

	if err := s.validateFailoverRuntimesTx(ctx, tx, sourceRuntimeID, targetRuntimeID); err != nil {
		return err
	}
	if sourceRuntimeID == targetRuntimeID {
		return ErrInvalidInput
	}
	op.SourceRuntimeID = sourceRuntimeID
	op.TargetRuntimeID = targetRuntimeID
	if op.DesiredSpec == nil {
		op.DesiredSpec = cloneAppSpec(&app.Spec)
	}

	return nil
}

func (s *Store) prepareDatabaseLocalizationTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	if err := requireIdleAppTx(ctx, tx, app.ID); err != nil {
		return err
	}
	postgresSpec := ManagedPostgresSpecForOperation(app, op.ServiceID)
	if postgresSpec == nil {
		return ErrInvalidInput
	}
	sourceRuntimeID := strings.TrimSpace(postgresSpec.RuntimeID)
	if sourceRuntimeID == "" {
		sourceRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
	if targetRuntimeID == "" && op.DesiredSpec != nil && op.DesiredSpec.Postgres != nil {
		targetRuntimeID = strings.TrimSpace(op.DesiredSpec.Postgres.RuntimeID)
	}
	if targetRuntimeID == "" {
		targetRuntimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	if sourceRuntimeID == "" || targetRuntimeID == "" {
		return ErrInvalidInput
	}

	if err := s.requireVisibleOperationTargetTx(ctx, tx, app.TenantID, targetRuntimeID); err != nil {
		return err
	}
	if err := s.validateFailoverRuntimesTx(ctx, tx, sourceRuntimeID, targetRuntimeID); err != nil {
		return err
	}
	if op.DesiredSpec == nil {
		op.DesiredSpec = cloneAppSpec(&app.Spec)
	}
	if op.DesiredSpec == nil {
		return ErrInvalidInput
	}
	if err := normalizeAppSpecResources(op.DesiredSpec); err != nil {
		return err
	}
	if err := validateAppNetworkMode(*op.DesiredSpec); err != nil {
		return err
	}
	if op.DesiredSpec.Postgres == nil {
		op.DesiredSpec.Postgres = model.CloneAppPostgresSpec(postgresSpec)
	}
	op.DesiredSpec.Postgres.RuntimeID = targetRuntimeID
	if op.Type == storagerecovery.OperationType {
		op.DesiredSpec.Postgres.Instances = postgresSpec.Instances
		op.DesiredSpec.Postgres.SynchronousReplicas = postgresSpec.SynchronousReplicas
	} else if placement.ManagedPostgresStorageGrowthInPlace(postgresSpec, op.DesiredSpec.Postgres, sourceRuntimeID, targetRuntimeID, op.DesiredSpec.Postgres.PrimaryNodeName) {
		size := op.DesiredSpec.Postgres.StorageSize
		op.DesiredSpec.Postgres = model.CloneAppPostgresSpec(postgresSpec)
		op.DesiredSpec.Postgres.StorageSize = size
	} else {
		op.DesiredSpec.Postgres.FailoverTargetRuntimeID = ""
		op.DesiredSpec.Postgres.Instances = 1
		op.DesiredSpec.Postgres.SynchronousReplicas = 0
		op.DesiredSpec.Postgres.PrimaryPlacementPendingRebalance = false
	}
	if err := validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres); err != nil {
		return err
	}
	runtimeType, err := s.pgRuntimeTypeTx(ctx, tx, op.DesiredSpec.RuntimeID)
	if err != nil {
		return err
	}

	if err := validateWorkloadRuntime(*op.DesiredSpec, runtimeType); err != nil {
		return err
	}
	op.SourceRuntimeID = sourceRuntimeID
	op.TargetRuntimeID = targetRuntimeID

	return nil
}
