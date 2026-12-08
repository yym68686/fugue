package store

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/model"
	"strings"
	"time"
)

const ManagedPostgresAutoCPURequestActorPrefix = "fugue-controller/postgres-cpu-request"
const LegacyManagedPostgresAutoCPURequestActorPrefix = "fugue-controller/postgres-cpu-request-downscale"
const ManagedPostgresAutoCPULimitActorPrefix = "fugue-controller/postgres-cpu-limit-upscale"
const ManagedPostgresAutoMemoryRequestActorPrefix = "fugue-controller/postgres-memory-request"
const ManagedPostgresRestoreRuntimeActorPrefix = "fugue-controller/postgres-restore-runtime-resources"

func IsManagedPostgresAutomaticCPURequest(op model.Operation) bool {
	return op.RequestedByType == model.ActorTypeSystem &&
		(strings.HasPrefix(op.RequestedByID, ManagedPostgresAutoCPURequestActorPrefix+"/") ||
			strings.HasPrefix(op.RequestedByID, LegacyManagedPostgresAutoCPURequestActorPrefix+"/"))
}

// Defer repeated CPU recommendations after a failed or recently completed
// automatic resize. The lifecycle transaction separately excludes active work.
func (s *Store) ManagedPostgresAutoCPURequestBackoff(ctx context.Context, tenantID, serviceID string, now time.Time) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var blocked bool
	err := s.db.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1 FROM fugue_operations
    WHERE tenant_id = $1 AND service_id = $2 AND type = $3 AND requested_by_type = $4
      AND (starts_with(requested_by_id, $5) OR starts_with(requested_by_id, $6))
      AND ((status = $7 AND updated_at > $8) OR (status = $9 AND updated_at > $10))
)`, tenantID, serviceID, model.OperationTypeDatabaseResize, model.ActorTypeSystem,
		ManagedPostgresAutoCPURequestActorPrefix+"/", LegacyManagedPostgresAutoCPURequestActorPrefix+"/",
		model.OperationStatusFailed, now.Add(-6*time.Hour), model.OperationStatusCompleted, now.Add(-time.Hour)).Scan(&blocked)
	if err != nil {
		return false, fmt.Errorf("read PostgreSQL CPU request resize backoff: %w", err)
	}
	return blocked, nil
}

// normalizeManagedPostgresResizeTarget requires a complete resource envelope.
// A zero CPU limit preserves an existing unlimited allowance. The live resize
// preflight rejects removal of a configured limit; other fields stay positive.
func normalizeManagedPostgresResizeTarget(target *model.ResourceSpec) (*model.ResourceSpec, error) {
	if target == nil {
		return nil, ErrInvalidInput
	}
	normalized, err := normalizeWorkloadResources(target, model.ResourceSpec{})
	if err != nil {
		return nil, err
	}
	if normalized.CPUMilliCores <= 0 || normalized.MemoryMebibytes <= 0 ||
		normalized.CPULimitMilliCores < 0 || normalized.MemoryLimitMebibytes <= 0 {
		return nil, ErrInvalidInput
	}
	return normalized, nil
}

// prepareManagedPostgresResizeOperation narrows an untrusted operation request
// to one owned or exclusively bound PostgreSQL service and one complete runtime
// resource target. All caller-supplied AppSpec and source fields are discarded
// so the operation cannot smuggle an app deploy or a CNPG bootstrap change.
func prepareManagedPostgresResizeOperation(app model.App, op *model.Operation) error {
	if op == nil || strings.TrimSpace(op.ServiceID) == "" ||
		op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		return ErrInvalidInput
	}
	targetResources, err := normalizeManagedPostgresResizeTarget(op.DesiredSpec.Postgres.RuntimeResources)
	if err != nil {
		return err
	}
	target, err := ManagedPostgresOperationTargetForApp(app, op.ServiceID)
	if err != nil || target == nil || target.Service == nil ||
		strings.TrimSpace(target.ServiceID) == "" || (strings.TrimSpace(target.Service.OwnerAppID) != "" && !target.AppOwned) {
		return ErrInvalidInput
	}
	// The public resize contract remains app-owned. Only the internal automatic
	// operations may resize an exclusively bound standalone database.
	restore := strings.HasPrefix(op.RequestedByID, ManagedPostgresRestoreRuntimeActorPrefix+"/")
	if restore && (op.RequestedByType != model.ActorTypeSystem || target.Postgres.RuntimeResources == nil ||
		*target.Postgres.RuntimeResources != *targetResources) {
		return ErrConflict
	}
	if strings.HasPrefix(op.RequestedByID, ManagedPostgresAutoCPULimitActorPrefix+"/") &&
		(op.RequestedByType != model.ActorTypeSystem || !target.AppOwned) {
		return ErrConflict
	}
	if !target.AppOwned && (op.RequestedByType != model.ActorTypeSystem ||
		(!IsManagedPostgresAutomaticCPURequest(*op) &&
			!strings.HasPrefix(op.RequestedByID, ManagedPostgresAutoMemoryRequestActorPrefix+"/") && !restore)) {
		return ErrConflict
	}
	if target.Postgres.Suspended {
		return ErrConflict
	}
	currentResources := target.Postgres.RuntimeResources
	if currentResources == nil {
		currentResources = target.Postgres.Resources
	}
	if targetResources.CPULimitMilliCores == 0 && currentResources != nil && currentResources.CPULimitMilliCores > 0 {
		return ErrInvalidInput
	}

	desiredSpec := cloneAppSpec(&app.Spec)
	if desiredSpec == nil {
		return ErrInvalidInput
	}
	postgres := model.CloneAppPostgresSpec(&target.Postgres)
	postgres.RuntimeResources = model.CloneResourceSpec(targetResources)
	if err := normalizePostgresSpecResources(postgres); err != nil {
		return err
	}
	if err := validateManagedPostgresSpecForAppName(app.Name, postgres); err != nil {
		return err
	}
	desiredSpec.Postgres = postgres

	runtimeID := strings.TrimSpace(postgres.RuntimeID)
	if runtimeID == "" {
		runtimeID = strings.TrimSpace(app.Spec.RuntimeID)
	}
	if runtimeID == "" {
		return ErrInvalidInput
	}
	op.ServiceID = strings.TrimSpace(target.ServiceID)
	op.SourceRuntimeID = runtimeID
	op.TargetRuntimeID = runtimeID
	op.DesiredReplicas = nil
	op.DesiredSpec = desiredSpec
	op.DesiredSource = nil
	op.DesiredOriginSource = nil
	return nil
}

func validateManagedPostgresResizeTargetState(state *storeProjection, app model.App, serviceID string) error {
	if state == nil {
		return ErrInvalidInput
	}
	serviceID = strings.TrimSpace(serviceID)
	serviceIndex := findBackingService(state, serviceID)
	if serviceID == "" || serviceIndex < 0 {
		return ErrInvalidInput
	}
	service := state.BackingServices[serviceIndex]
	if service.TenantID != app.TenantID || service.ProjectID != app.ProjectID ||
		!isManagedPostgresService(service) || service.Spec.Postgres == nil {
		return ErrInvalidInput
	}
	if owner := strings.TrimSpace(service.OwnerAppID); owner != "" && owner != strings.TrimSpace(app.ID) {
		return ErrConflict
	}
	if service.Spec.Postgres.Suspended {
		return ErrConflict
	}
	bindingCount := 0
	for _, binding := range state.ServiceBindings {
		if strings.TrimSpace(binding.ServiceID) != serviceID {
			continue
		}
		bindingCount++
		if strings.TrimSpace(binding.AppID) != strings.TrimSpace(app.ID) || binding.TenantID != app.TenantID {
			return ErrConflict
		}
	}
	if bindingCount != 1 {
		return ErrConflict
	}
	return nil
}

func applyManagedPostgresResizeState(state *storeProjection, app *model.App, op *model.Operation) error {
	if state == nil || app == nil || op == nil || op.Type != model.OperationTypeDatabaseResize ||
		op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		return ErrInvalidInput
	}
	targetResources, err := normalizeManagedPostgresResizeTarget(op.DesiredSpec.Postgres.RuntimeResources)
	if err != nil {
		return err
	}
	if err := validateManagedPostgresResizeTargetState(state, *app, op.ServiceID); err != nil {
		return err
	}
	serviceIndex := findBackingService(state, strings.TrimSpace(op.ServiceID))
	service := cloneBackingService(state.BackingServices[serviceIndex])
	postgres := model.CloneAppPostgresSpec(service.Spec.Postgres)
	postgres.RuntimeResources = model.CloneResourceSpec(targetResources)
	service.Spec.Postgres = postgres
	service.UpdatedAt = time.Now().UTC()
	state.BackingServices[serviceIndex] = service
	return nil
}

func (s *Store) pgValidateManagedPostgresResizeTargetTx(
	ctx context.Context,
	tx *sql.Tx,
	app *model.App,
	serviceID string,
) (model.BackingService, error) {
	if app == nil {
		return model.BackingService{}, ErrInvalidInput
	}
	serviceID = strings.TrimSpace(serviceID)
	if serviceID == "" {
		return model.BackingService{}, ErrInvalidInput
	}
	service, err := s.pgGetBackingServiceTx(ctx, tx, serviceID, true)
	if err != nil {
		return model.BackingService{}, mapDBErr(err)
	}
	if service.TenantID != app.TenantID || service.ProjectID != app.ProjectID ||
		!isManagedPostgresService(service) || service.Spec.Postgres == nil {
		return model.BackingService{}, ErrInvalidInput
	}
	if owner := strings.TrimSpace(service.OwnerAppID); owner != "" && owner != strings.TrimSpace(app.ID) {
		return model.BackingService{}, ErrConflict
	}
	if service.Spec.Postgres.Suspended {
		return model.BackingService{}, ErrConflict
	}

	rows, err := tx.QueryContext(ctx, `
SELECT tenant_id, app_id
FROM fugue_service_bindings
WHERE service_id = $1
FOR UPDATE
`, serviceID)
	if err != nil {
		return model.BackingService{}, fmt.Errorf("list resize target bindings: %w", err)
	}
	defer rows.Close()
	bindingCount := 0
	for rows.Next() {
		var tenantID, appID string
		if err := rows.Scan(&tenantID, &appID); err != nil {
			return model.BackingService{}, fmt.Errorf("scan resize target binding: %w", err)
		}
		bindingCount++
		if tenantID != app.TenantID || strings.TrimSpace(appID) != strings.TrimSpace(app.ID) {
			return model.BackingService{}, ErrConflict
		}
	}
	if err := rows.Err(); err != nil {
		return model.BackingService{}, fmt.Errorf("iterate resize target bindings: %w", err)
	}
	if bindingCount != 1 {
		return model.BackingService{}, ErrConflict
	}
	return service, nil
}

func (s *Store) pgApplyManagedPostgresResizeTx(
	ctx context.Context,
	tx *sql.Tx,
	app *model.App,
	op *model.Operation,
) error {
	if app == nil || op == nil || op.Type != model.OperationTypeDatabaseResize ||
		op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		return ErrInvalidInput
	}
	targetResources, err := normalizeManagedPostgresResizeTarget(op.DesiredSpec.Postgres.RuntimeResources)
	if err != nil {
		return err
	}
	service, err := s.pgValidateManagedPostgresResizeTargetTx(ctx, tx, app, op.ServiceID)
	if err != nil {
		return err
	}
	postgres := model.CloneAppPostgresSpec(service.Spec.Postgres)
	postgres.RuntimeResources = model.CloneResourceSpec(targetResources)
	service.Spec.Postgres = postgres
	service.UpdatedAt = time.Now().UTC()
	return s.pgUpdateBackingServiceTx(ctx, tx, service)
}

func (s *Store) pgHasActiveAppDatabaseRestoreRunForManagedPostgresTx(
	ctx context.Context,
	tx *sql.Tx,
	app model.App,
) (bool, error) {
	var active bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_backup_restore_runs
	WHERE app_id = $1
	  AND status IN ($2, $3)
)
`, strings.TrimSpace(app.ID), model.BackupRestoreStatusPlanned, model.BackupRestoreStatusRunning).Scan(&active); err != nil {
		return false, fmt.Errorf("check active app database restore for managed postgres: %w", err)
	}
	return active, nil
}
