package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	placement "fugue/internal/manageddbplacement"
	"fugue/internal/model"
	"fugue/internal/pgimage"
	"fugue/internal/storagecapacity"
	"fugue/internal/storagerecovery"
	"fugue/internal/store/internal/billingpausepg"
	"fugue/internal/store/operationread"
)

func (s *Store) pgCreateOperation(op model.Operation, policy operationCreatePolicy) (model.Operation, operationCreateOutcome, error) {
	// Only the admin transfer planner can issue an ownership change.
	if op.Type == model.OperationTypeProjectTransfer || op.ProjectTransfer != nil {
		return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("begin create operation transaction: %w", err)
	}
	defer tx.Rollback()

	// Every app operation creation serializes on the app row. This closes the
	// race where a scale/deploy could be queued after suspend was accepted but
	// before the suspended desired state was persisted.
	app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, mapDBErr(err)
	}
	if app.TenantID != op.TenantID {
		return model.Operation{}, operationCreateOutcome{}, ErrNotFound
	}
	var recoveryPlan placement.RecoveryPlan
	if policy.AppDatabaseRecovery != nil {
		var existing model.Operation
		recoveryPlan, existing, err = s.pgPrepareAppDatabaseRecovery(ctx, tx, app, &op, *policy.AppDatabaseRecovery)
		if err != nil || existing.ID != "" || policy.AppDatabaseRecovery.DryRun {
			return existing, operationCreateOutcome{ReusedExistingOperation: existing.ID != "", AppDatabaseRecoveryPlan: recoveryPlan}, err
		}
	}
	// A receipt can be replayed while its own operation holds the app.
	held, err := appMutationHeldTx(ctx, tx, app.ID)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if policy.IdempotencyKey != "" {
		record, err := s.pgGetIdempotencyRecordTx(ctx, tx, policy.IdempotencyScope, op.TenantID, policy.IdempotencyKey, false)
		if err == nil {
			if record.RequestHash != policy.RequestHash {
				return model.Operation{}, operationCreateOutcome{}, ErrIdempotencyMismatch
			}
			existing, err := s.pgGetOperationTx(ctx, tx, record.OperationID, false)
			return existing, operationCreateOutcome{ReusedExistingOperation: true}, mapDBErr(err)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.Operation{}, operationCreateOutcome{}, err
		}
	}
	if held {
		return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("%w: app has an active recovery, transfer or storage capacity hold", ErrConflict)
	}
	if err := s.pgHydrateAppBackingServicesWithQueryer(ctx, tx, &app); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}

	if err := s.prepareOperationSpecTx(ctx, tx, app, &op, policy); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	var existing model.Operation
	switch op.Type {
	case model.OperationTypeImport:
		existing, err = s.prepareImportTx(ctx, tx, app, &op, policy)
	case model.OperationTypeDeploy:
		if err := s.prepareWorkloadSpecTx(ctx, tx, app, &op); err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if policy.RejectActiveDeployForApp {
			active, found, err := s.pgFirstActiveDeployOperationForAppTx(ctx, tx, app.ID, op.TenantID)
			if err != nil {
				return model.Operation{}, operationCreateOutcome{}, err
			}
			if found {
				return model.Operation{}, operationCreateOutcome{
					Decision:            AutoscalingDeployDecisionActiveDeployExists,
					ExistingOperationID: active.ID,
				}, nil
			}
		}
		if policy.RejectNoopDeploy && deployOperationDesiredStateAlreadyCurrent(op, app) {
			return model.Operation{}, operationCreateOutcome{Decision: AutoscalingDeployDecisionAlreadyCurrent}, nil
		}
	case model.OperationTypeScale:
		if op.DesiredReplicas == nil || *op.DesiredReplicas < 0 {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		if model.AppUsesExclusiveStorageWriter(app.Spec) && *op.DesiredReplicas > 1 {
			return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("%w: exclusive persistent storage supports at most one replica", ErrInvalidInput)
		}
		op.TargetRuntimeID = app.Spec.RuntimeID
	case model.OperationTypeDelete:
		if strings.TrimSpace(app.Spec.RuntimeID) == "" {
			return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
		}
		op.SourceRuntimeID = app.Spec.RuntimeID
		op.TargetRuntimeID = app.Spec.RuntimeID
	case model.OperationTypeAppStorageCapacity:
		err = s.prepareStorageCapacityTx(ctx, tx, app, &op, policy.StorageCapacity)
	case model.OperationTypeAppStorageUnmount:
		op.TargetRuntimeID = app.Spec.RuntimeID

	case model.OperationTypeMigrate:
		err = s.prepareMigrationTx(ctx, tx, app, &op)
	case model.OperationTypeFailover:
		err = s.prepareFailoverTx(ctx, tx, app, &op)
	case model.OperationTypeDatabaseSwitchover:
		err = s.prepareDatabaseSwitchoverTx(ctx, tx, app, &op)
	case model.OperationTypeDatabaseLocalize, storagerecovery.OperationType:
		err = s.prepareDatabaseLocalizationTx(ctx, tx, app, &op)
	case model.OperationTypeDatabaseSuspend, model.OperationTypeDatabaseResume, model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, pgimage.OperationType, model.OperationTypeDatabaseResize:
		existing, err = s.prepareDatabaseMaintenanceTx(ctx, tx, &app, &op)
	case model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize, model.OperationTypeAppMemoryLimitResize:
		err = s.prepareAppResizeTx(ctx, tx, app, &op)
	default:
		return model.Operation{}, operationCreateOutcome{}, ErrInvalidInput
	}
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if existing.ID != "" {
		return existing, operationCreateOutcome{ExistingOperationID: existing.ID, ReusedExistingOperation: true}, nil
	}

	if operationWouldRunApp(app, op) && appHasSuspendedManagedPostgres(app) {
		return model.Operation{}, operationCreateOutcome{}, ErrConflict
	}
	if err := pgValidateOperationRuntimeReservationsTx(ctx, tx, app.ProjectID, op); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if policy.PostgresResizePreflight != nil {
		blocked, err := s.pgCheckAutomaticPostgresResizePreflight(ctx, tx, app, op, policy.PostgresResizePreflight)
		if err != nil {
			return model.Operation{}, operationCreateOutcome{}, err
		}
		if blocked {
			return model.Operation{}, operationCreateOutcome{}, tx.Commit()
		}
	}

	now := time.Now().UTC()
	op.DesiredSpec = cloneAppSpec(op.DesiredSpec)
	op.DesiredSource = cloneAppSource(op.DesiredSource)
	op.DesiredOriginSource = cloneAppSource(op.DesiredOriginSource)

	if err := s.validateOperationBillingTx(ctx, tx, app, op, now); err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	// Still under the app row lock: reject a new mutation before persistence,
	// without replacing the existing actionable database validation errors.
	activeCPUResize, err := s.pgHasActiveAppRequestResizeTx(ctx, tx, app.ID)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if activeCPUResize {
		return model.Operation{}, operationCreateOutcome{}, ErrConflict
	}

	op, err = s.insertQueuedOperationTx(ctx, tx, app, op, policy, now)
	if err != nil {
		return model.Operation{}, operationCreateOutcome{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.Operation{}, operationCreateOutcome{}, fmt.Errorf("commit create operation transaction: %w", err)
	}
	return op, operationCreateOutcome{Decision: AutoscalingDeployDecisionQueued, AppDatabaseRecoveryPlan: recoveryPlan}, nil
}

func (s *Store) prepareOperationSpecTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation, policy operationCreatePolicy) error {
	if policy.AppDatabaseLocalization != nil {
		desired, target, err := placement.PrepareLocalization(app, OwnedManagedPostgresSpec(app), *policy.AppDatabaseLocalization)
		if err != nil {
			return err
		}
		op.DesiredSpec = &desired
		op.TargetRuntimeID = target
	}
	if err := rebaseImportDeployConfiguration(op, app, policy.ImportConfigBase); err != nil {
		return err
	}
	if err := reconcileAppRequestResizeSnapshot(op, app); err != nil {
		return err
	}
	if op.Type == model.OperationTypeImport || op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeAppStorageUnmount {
		op.ConfigBaseSpec = cloneAppSpec(&app.Spec)
	}
	if err := lockDataReferencesTx(ctx, tx, op.TenantID, op.DesiredSpec); err != nil {
		return err
	}
	if policy.ExpectedAppSpecHash != "" {
		if model.AppSpecSHA256(app.Spec) != policy.ExpectedAppSpecHash {
			if policy.StorageCapacity != nil {
				return storagecapacity.RevisionChanged()
			}
			return ErrConflict
		}

		if err := requireIdleAppTx(ctx, tx, app.ID); err != nil {
			return err
		}
	}
	if op.DesiredSpec != nil && op.DesiredSpec.PersistentStorage != nil && app.Spec.PersistentStorage == nil && app.Spec.Workspace == nil && (op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeImport) {
		if err := s.prepareFirstStorageTx(ctx, tx, app, op); err != nil {
			return err
		}
	} else if err := preserveStorageContract(app, op); err != nil {
		return err
	}
	if err := validateStorageUnmountOperation(*op, app, policy.ExpectedAppSpecHash); err != nil {
		return err
	}

	if op.DesiredSpec != nil && appliesGeneratedConfiguration(op.Type) {
		if err := reconcileManagedPostgresRuntimeResources(op.DesiredSpec.Postgres, ManagedPostgresSpecForOperation(app, op.ServiceID)); err != nil {
			return err
		}
		if err := applyGeneratedEnvSpec(op.DesiredSpec, &app.Spec); err != nil {
			return err
		}
		if err := ensureManagedPostgresPasswordWithExisting(op.DesiredSpec.Postgres, OwnedManagedPostgresSpec(app)); err != nil {
			return err
		}
		if err := validateManagedPostgresSuspensionForOperation(
			op.Type,
			op.DesiredSpec.Postgres,
			ManagedPostgresSpecForOperation(app, op.ServiceID),
		); err != nil {
			return err
		}
	}
	if !isManagedPostgresExclusiveMutationOperationType(op.Type) {
		activeDatabaseMutation, err := s.pgHasInFlightManagedPostgresExclusiveMutationTx(ctx, tx, app.ID, "")
		if err != nil {
			return err
		}
		if activeDatabaseMutation {
			return ErrConflict
		}
	}

	return validateManagedPostgresActiveForOperation(app, *op)
}

// In-place changes and storage removal must retain the existing configuration.
func appliesGeneratedConfiguration(operationType string) bool {
	switch operationType {
	case model.OperationTypeAppStorageCapacity, model.OperationTypeAppStorageUnmount, model.OperationTypeDatabaseSourceRetire, model.OperationTypeDatabaseReplicaRetire, pgimage.OperationType, model.OperationTypeDatabaseResize:
		return false
	default:
		return !model.IsAppInPlaceResize(operationType)
	}
}

func requireIdleAppTx(ctx context.Context, tx *sql.Tx, appID string) error {
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_operations
 WHERE (app_id=$1 OR (`+transferCoversAppSQL+`)) AND status IN ($2,$3,$4))`, appID, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&active); err != nil {
		return fmt.Errorf("check in-flight app operations: %w", err)
	}
	if active {
		return ErrConflict
	}
	return nil
}

func (s *Store) prepareImportTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation, policy operationCreatePolicy) (model.Operation, error) {
	if op.DesiredSpec == nil || op.DesiredSource == nil {
		return model.Operation{}, ErrInvalidInput
	}
	if !isQueuedImportSourceType(op.DesiredSource.Type) {
		return model.Operation{}, ErrInvalidInput
	}
	if policy.ReuseActiveImageRebuildForApp || policy.RejectActiveImportForApp {
		existing, err := scanOperation(tx.QueryRowContext(ctx, `
SELECT `+operationread.Columns+`
FROM fugue_operations
WHERE app_id = $1
  AND tenant_id = $2
  AND type = $3
  AND status IN ($4, $5, $6)
ORDER BY created_at ASC, id ASC
LIMIT 1
`, app.ID, app.TenantID, model.OperationTypeImport, model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent))
		switch {
		case err == nil && policy.ReuseActiveImageRebuildForApp &&
			existing.RequestedByType == model.ActorTypeSystem &&
			existing.RequestedByID == model.OperationRequestedByImageRebuild:
			return existing, nil
		case err == nil && policy.RejectActiveImportForApp:
			return model.Operation{}, ErrConflict
		case err != nil && !errors.Is(err, sql.ErrNoRows):
			return model.Operation{}, fmt.Errorf("query active image rebuild operation for app %s: %w", app.ID, err)
		}
	}

	return model.Operation{}, s.prepareWorkloadSpecTx(ctx, tx, app, op)
}

// Import, deployment and migration share validation of the requested workload.
// A migration without a new spec keeps the current workload unchanged.
func (s *Store) prepareWorkloadSpecTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	if op.DesiredSpec == nil {
		return ErrInvalidInput
	}
	if err := normalizeAppSpecResources(op.DesiredSpec); err != nil {
		return err
	}
	if err := validateAppNetworkMode(*op.DesiredSpec); err != nil {
		return err
	}
	if err := validateManagedPostgresSpecForAppName(app.Name, op.DesiredSpec.Postgres); err != nil {
		return err
	}

	if op.Type == model.OperationTypeMigrate {
		targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
		if strings.TrimSpace(op.DesiredSpec.RuntimeID) == "" {
			op.DesiredSpec.RuntimeID = targetRuntimeID
		}
		if strings.TrimSpace(op.DesiredSpec.RuntimeID) != targetRuntimeID {
			return ErrInvalidInput
		}

	}
	runtimeType, err := s.usableOperationRuntimeTypeTx(ctx, tx, app, op.DesiredSpec.RuntimeID)
	if err != nil {
		return err
	}
	if err := validateWorkloadRuntime(*op.DesiredSpec, runtimeType); err != nil {
		return err
	}
	var standby []string
	if op.DesiredSpec.Failover != nil {
		standby = append(standby, op.DesiredSpec.Failover.TargetRuntimeID)
	}
	standby = append(standby, appManagedPostgresReferencedRuntimeIDs(*op.DesiredSpec)...)
	for _, runtimeID := range standby {
		runtimeType, err := s.usableOperationRuntimeTypeTx(ctx, tx, app, runtimeID)
		if err != nil {
			return err
		}
		if err := validateFailoverTargetRuntimeType(runtimeType); err != nil {
			return err
		}
	}
	op.TargetRuntimeID = op.DesiredSpec.RuntimeID
	return nil
}

func validateWorkloadRuntime(spec model.AppSpec, runtimeType string) error {
	if err := validateWorkspaceSpecForRuntime(spec, runtimeType); err != nil {
		return err
	}
	if err := validateFailoverSpec(spec); err != nil {
		return err
	}

	return validateManagedPostgresRuntimeSpec(spec.RuntimeID, derefPostgresSpec(spec.Postgres))
}

func (s *Store) usableOperationRuntimeTypeTx(ctx context.Context, tx *sql.Tx, app model.App, runtimeID string) (string, error) {
	usable, err := s.pgRuntimeUsableForAppOperationTx(ctx, tx, app, runtimeID, app.TenantID)
	if err != nil {
		return "", err
	}
	if !usable {
		return "", ErrNotFound
	}
	return s.pgRuntimeTypeTx(ctx, tx, runtimeID)
}

func (s *Store) prepareAppResizeTx(ctx context.Context, tx *sql.Tx, app model.App, op *model.Operation) error {
	if err := requireIdleAppTx(ctx, tx, app.ID); err != nil {
		return err
	}
	rt, err := s.pgGetRuntimeTx(ctx, tx, app.Spec.RuntimeID, false)
	if err != nil {
		return err
	}
	if rt.Type != model.RuntimeTypeManagedShared && rt.Type != model.RuntimeTypeManagedOwned {
		return ErrInvalidInput
	}

	return prepareAppRequestResizeOperation(app, op)
}

func (s *Store) validateOperationBillingTx(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, now time.Time) error {
	billing, billingState, _, err := s.pgAccrueTenantBillingTx(ctx, tx, app.TenantID, now)
	if err != nil {
		return err
	}
	if billingState.ResourceLedger[app.TenantID].Account && (op.Type == model.OperationTypeImport || op.DesiredSource != nil || op.DesiredOriginSource != nil) {
		return accountImageBlocker()
	}
	currentTotal, nextTotal, err := projectedTenantManagedTotalsWithBilling(&billingState, app, op, billing)
	if err != nil {
		return err
	}
	currentPublicHourlyRateMicroCents, nextPublicHourlyRateMicroCents, err := projectedTenantPublicRuntimeHourlyRates(&billingState, app, op)
	if err != nil {
		return err
	}
	if err := validateTenantOperationBilling(
		billing,
		currentTotal,
		nextTotal,
		currentPublicHourlyRateMicroCents,
		nextPublicHourlyRateMicroCents,
	); err != nil {
		return err
	}
	if op.Type == model.OperationTypeAppMemoryLimitResize && isOOMRightSizingActor(op) &&
		(billing.ManagedCap.MemoryMebibytes <= 0 || op.DesiredSpec.Resources.MemoryLimitMebibytes > billing.ManagedCap.MemoryMebibytes/int64(app.Spec.Replicas)) {
		return ErrBillingCapExceeded
	}
	if operationWouldRunApp(app, op) || model.IsAppInPlaceResize(op.Type) {
		if held, err := billingpausepg.Held(ctx, tx, app.TenantID, app.ID); err != nil {
			return err
		} else if held {
			return ErrBillingWorkloadPaused
		}
	}
	if op.ServiceID != "" && op.Type != model.OperationTypeDatabaseSuspend {
		if held, err := billingpausepg.Held(ctx, tx, app.TenantID, op.ServiceID); err != nil {
			return err
		} else if held {
			return ErrBillingWorkloadPaused
		}
	}

	return nil
}

func (s *Store) insertQueuedOperationTx(ctx context.Context, tx *sql.Tx, app model.App, op model.Operation, policy operationCreatePolicy, now time.Time) (model.Operation, error) {
	if op.Type != model.OperationTypeAppStorageCapacity && !firstStorageDeploy(op) {
		op.ID = model.NewID("op")
	}
	op.OperationWait = model.OperationWait{}
	op.FailureCode = ""
	op.SchedulingFailure = nil
	op.Status = model.OperationStatusPending
	op.ExecutionMode = model.ExecutionModeManaged
	op.ResultMessage = defaultInFlightOperationMessage(op)
	op.CreatedAt = now
	op.UpdatedAt = now

	desiredSpecJSON, err := marshalNullableJSON(op.DesiredSpec)
	if err != nil {
		return model.Operation{}, err
	}
	desiredSourceJSON, err := marshalOperationSourceState(op)
	if err != nil {
		return model.Operation{}, err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_operations (`+operationread.Columns+`)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, '', '', '', $16, $17, NULL, NULL, jsonb_build_object('status', $4::text))
`, op.ID, op.TenantID, op.Type, op.Status, op.ExecutionMode, op.RequestedByType, op.RequestedByID, op.AppID, op.ServiceID, op.SourceRuntimeID, op.TargetRuntimeID, intPointerValue(op.DesiredReplicas), desiredSpecJSON, desiredSourceJSON, op.ResultMessage, op.CreatedAt, op.UpdatedAt); err != nil {
		return model.Operation{}, mapDBErr(err)
	}
	if op.Type == model.OperationTypeMigrate {
		if err := recordMigrationTransitionTx(ctx, tx, app, op); err != nil {
			return model.Operation{}, fmt.Errorf("initialize migration ledger for operation %s: %w", op.ID, err)
		}
	}
	if policy.ImportOperationID != "" {
		_, err = recordOperationEvidenceTx(ctx, tx, model.OperationEvidence{
			TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: policy.ImportOperationID,
			Type: "deploy_queued", Source: model.OperationEvidenceSourceImportController,
			Severity: model.OperationEvidenceSeverityInfo, Confidence: model.OperationEvidenceConfidenceConfirmed,
			Summary: "Build completed and deployment queued", RedactionStatus: model.OperationEvidenceRedactionRedacted,
			Payload: map[string]any{"queued_deploy_operation_id": op.ID, "configuration_baseline_recorded": policy.ImportConfigBase != nil}, PayloadVersion: 1,
		})
		if err != nil {
			return model.Operation{}, fmt.Errorf("link queued deployment to import: %w", err)
		}
	}
	if policy.SourceSessionID != "" {
		var raw []byte
		if err := tx.QueryRowContext(ctx, `SELECT document FROM fugue_source_upload_sessions WHERE id=$1 FOR UPDATE`, policy.SourceSessionID).Scan(&raw); err != nil {
			return model.Operation{}, mapDBErr(err)
		}
		var session model.SourceUploadSession
		if err := json.Unmarshal(raw, &session); err != nil {
			return model.Operation{}, err
		}
		if err := recordSourceSessionOperation(&session, op); err != nil {
			return model.Operation{}, err
		}
		raw, err = json.Marshal(session)
		if err != nil {
			return model.Operation{}, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_source_upload_sessions SET document=$2 WHERE id=$1`, session.ID, raw); err != nil {
			return model.Operation{}, err
		}
	}
	if err := applyInFlightOperationToAppModel(&app, &op); err != nil {
		return model.Operation{}, err
	}
	if status := app.Status.SourceSync; status != nil &&
		op.RequestedByType == model.ActorTypeBootstrap && op.RequestedByID == model.OperationRequestedByGitHubSyncController &&
		(op.Type == model.OperationTypeImport || op.Type == model.OperationTypeDeploy) &&
		op.DesiredOriginSource != nil && status.Provider == model.AppSourceSyncProviderGitHub &&
		status.LastCheckedCommitSHA != "" && strings.EqualFold(op.DesiredOriginSource.CommitSHA, status.LastCheckedCommitSHA) {
		// Persist the check's operation in the same transaction as admission.
		status.LastReleaseOperationID = op.ID
		status.LastReleaseCommitSHA = op.DesiredOriginSource.CommitSHA
	}
	if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
		return model.Operation{}, err
	}
	if err := s.notifyOperationTx(ctx, tx, op.ID); err != nil {
		return model.Operation{}, err
	}
	if policy.IdempotencyKey != "" {
		_, err := tx.ExecContext(ctx, `INSERT INTO fugue_idempotency_keys (scope,tenant_id,key,request_hash,status,app_id,operation_id,created_at,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8)`, policy.IdempotencyScope, op.TenantID, policy.IdempotencyKey, policy.RequestHash, model.IdempotencyStatusCompleted, op.AppID, op.ID, op.CreatedAt)
		if err != nil {
			return model.Operation{}, mapDBErr(err)
		}
	}

	return op, nil
}
