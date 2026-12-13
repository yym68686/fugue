package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"fugue/internal/model"
	"net"
	"strings"
	"time"
)

// ManagedPostgresPlacementWitness is the indivisible observation that binds a
// PostgreSQL primary Pod to both its node/runtime placement and the exact
// Fugue app/backing-service identity that owns the desired state mutation.
// PrimaryPod and PodIP are deliberately retained even though only NodeName and
// RuntimeID are persisted: callers must prove that all four physical identity
// fields came from the same observation before the store accepts a write.
type ManagedPostgresPlacementWitness struct {
	AppID       string
	TenantID    string
	ProjectID   string
	ServiceID   string
	ServiceName string
	RuntimeID   string
	NodeName    string
	PrimaryPod  string
	PodIP       string
}

// ManagedPostgresPlacementState is the complete placement-control slice of a
// managed PostgreSQL spec. Keeping the expected and desired slices explicit
// prevents a stale observer from overwriting unrelated database settings.
type ManagedPostgresPlacementState struct {
	RuntimeID                        string
	FailoverTargetRuntimeID          string
	PrimaryNodeName                  string
	Instances                        int
	SynchronousReplicas              int
	PrimaryPlacementPendingRebalance bool
}

type ManagedPostgresPlacementMutation struct {
	Witness  ManagedPostgresPlacementWitness
	Expected ManagedPostgresPlacementState
	Desired  ManagedPostgresPlacementState
}

func ManagedPostgresPlacementStateFromSpec(spec model.AppPostgresSpec) ManagedPostgresPlacementState {
	return normalizeManagedPostgresPlacementState(ManagedPostgresPlacementState{
		RuntimeID:                        spec.RuntimeID,
		FailoverTargetRuntimeID:          spec.FailoverTargetRuntimeID,
		PrimaryNodeName:                  spec.PrimaryNodeName,
		Instances:                        spec.Instances,
		SynchronousReplicas:              spec.SynchronousReplicas,
		PrimaryPlacementPendingRebalance: spec.PrimaryPlacementPendingRebalance,
	})
}

func normalizeManagedPostgresPlacementState(state ManagedPostgresPlacementState) ManagedPostgresPlacementState {
	state.RuntimeID = strings.TrimSpace(state.RuntimeID)
	state.FailoverTargetRuntimeID = strings.TrimSpace(state.FailoverTargetRuntimeID)
	state.PrimaryNodeName = strings.TrimSpace(state.PrimaryNodeName)
	return state
}

func normalizeManagedPostgresPlacementMutation(mutation ManagedPostgresPlacementMutation) (ManagedPostgresPlacementMutation, error) {
	witness := &mutation.Witness
	witness.AppID = strings.TrimSpace(witness.AppID)
	witness.TenantID = strings.TrimSpace(witness.TenantID)
	witness.ProjectID = strings.TrimSpace(witness.ProjectID)
	witness.ServiceID = strings.TrimSpace(witness.ServiceID)
	witness.ServiceName = model.NormalizePostgresServiceName(witness.ServiceName, "")
	witness.RuntimeID = strings.TrimSpace(witness.RuntimeID)
	witness.NodeName = strings.TrimSpace(witness.NodeName)
	witness.PrimaryPod = strings.TrimSpace(witness.PrimaryPod)
	witness.PodIP = strings.TrimSpace(witness.PodIP)
	mutation.Expected = normalizeManagedPostgresPlacementState(mutation.Expected)
	mutation.Desired = normalizeManagedPostgresPlacementState(mutation.Desired)

	if witness.AppID == "" || witness.TenantID == "" || witness.ProjectID == "" ||
		witness.ServiceName == "" || witness.RuntimeID == "" || witness.NodeName == "" ||
		witness.PrimaryPod == "" || witness.PodIP == "" || net.ParseIP(witness.PodIP) == nil ||
		mutation.Expected.RuntimeID == "" || mutation.Desired.RuntimeID == "" ||
		mutation.Desired.RuntimeID != witness.RuntimeID ||
		mutation.Desired.PrimaryNodeName != witness.NodeName ||
		mutation.Desired.Instances < 1 || mutation.Desired.SynchronousReplicas < 0 ||
		mutation.Desired.SynchronousReplicas >= mutation.Desired.Instances {
		return ManagedPostgresPlacementMutation{}, ErrInvalidInput
	}
	return mutation, nil
}

func managedPostgresPlacementStateEqual(left, right ManagedPostgresPlacementState) bool {
	left = normalizeManagedPostgresPlacementState(left)
	right = normalizeManagedPostgresPlacementState(right)
	return left == right
}

func managedPostgresIdlePlacementConsumesFailover(
	expected, desired ManagedPostgresPlacementState,
) (bool, error) {
	expected = normalizeManagedPostgresPlacementState(expected)
	desired = normalizeManagedPostgresPlacementState(desired)
	if expected.RuntimeID == desired.RuntimeID {
		if expected.FailoverTargetRuntimeID != desired.FailoverTargetRuntimeID ||
			expected.Instances != desired.Instances ||
			expected.SynchronousReplicas != desired.SynchronousReplicas ||
			expected.PrimaryPlacementPendingRebalance != desired.PrimaryPlacementPendingRebalance {
			return false, ErrConflict
		}
		return false, nil
	}
	if expected.FailoverTargetRuntimeID == "" ||
		expected.FailoverTargetRuntimeID != desired.RuntimeID ||
		desired.FailoverTargetRuntimeID != "" ||
		desired.Instances != 1 || desired.SynchronousReplicas != 0 ||
		desired.PrimaryPlacementPendingRebalance {
		return false, ErrConflict
	}
	return true, nil
}

func applyManagedPostgresPlacementState(spec *model.AppPostgresSpec, state ManagedPostgresPlacementState) {
	if spec == nil {
		return
	}
	state = normalizeManagedPostgresPlacementState(state)
	spec.RuntimeID = state.RuntimeID
	spec.FailoverTargetRuntimeID = state.FailoverTargetRuntimeID
	spec.PrimaryNodeName = state.PrimaryNodeName
	spec.Instances = state.Instances
	spec.SynchronousReplicas = state.SynchronousReplicas
	spec.PrimaryPlacementPendingRebalance = state.PrimaryPlacementPendingRebalance
}

func validateManagedPostgresPlacementIdentity(
	app model.App,
	target *ManagedPostgresOperationTarget,
	witness ManagedPostgresPlacementWitness,
	bindingCount int,
) error {
	if strings.TrimSpace(app.ID) != witness.AppID ||
		strings.TrimSpace(app.TenantID) != witness.TenantID ||
		strings.TrimSpace(app.ProjectID) != witness.ProjectID {
		return ErrNotFound
	}
	if target == nil || strings.TrimSpace(target.ServiceID) != witness.ServiceID {
		return ErrNotFound
	}
	if model.NormalizePostgresServiceName(target.Postgres.ServiceName, "") != witness.ServiceName {
		return ErrConflict
	}

	if witness.ServiceID == "" {
		if target.Service != nil || app.Spec.Postgres == nil {
			return ErrNotFound
		}
		return nil
	}
	if target.Service == nil || strings.TrimSpace(target.Service.ID) != witness.ServiceID ||
		strings.TrimSpace(target.Service.TenantID) != witness.TenantID ||
		strings.TrimSpace(target.Service.ProjectID) != witness.ProjectID ||
		!isManagedPostgresService(*target.Service) || target.Service.Spec.Postgres == nil ||
		isDeletedBackingService(*target.Service) {
		return ErrNotFound
	}
	if !app.HasServiceBinding(witness.ServiceID) || bindingCount != 1 {
		return ErrConflict
	}
	bindingFound := false
	for _, binding := range app.Bindings {
		if strings.TrimSpace(binding.ServiceID) != witness.ServiceID {
			continue
		}
		if strings.TrimSpace(binding.AppID) != witness.AppID ||
			strings.TrimSpace(binding.TenantID) != witness.TenantID {
			return ErrNotFound
		}
		bindingFound = true
		break
	}
	if !bindingFound {
		return ErrNotFound
	}

	ownerAppID := strings.TrimSpace(target.Service.OwnerAppID)
	switch ownerAppID {
	case witness.AppID:
		return nil
	case "":
		return nil
	default:
		return ErrNotFound
	}
}

// SyncObservedManagedPostgresPlacement persists an idle placement correction.
// The no-active-operation check and exact app/service/snapshot validation live
// in the same store critical section as the write, closing the controller-side
// check/use race for both app-owned and independently bound databases.
func (s *Store) SyncObservedManagedPostgresPlacement(mutation ManagedPostgresPlacementMutation) (model.App, error) {
	mutation, err := normalizeManagedPostgresPlacementMutation(mutation)
	if err != nil {
		return model.App{}, err
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.App, error) {

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return model.App{}, fmt.Errorf("begin sync managed postgres placement transaction: %w", err)
		}
		defer tx.Rollback()

		app, err := s.pgGetAppTx(ctx, tx, mutation.Witness.AppID, true)
		if err != nil {
			return model.App{}, mapDBErr(err)
		}
		if isDeletedApp(app) || strings.TrimSpace(app.TenantID) != mutation.Witness.TenantID ||
			strings.TrimSpace(app.ProjectID) != mutation.Witness.ProjectID {
			return model.App{}, ErrNotFound
		}
		activeCount, err := s.pgCountActiveOperationsForManagedPostgresPlacementTargetTx(
			ctx, tx, mutation.Witness.AppID, mutation.Witness.ServiceID,
		)
		if err != nil {
			return model.App{}, err
		}
		if activeCount != 0 {
			return model.App{}, ErrConflict
		}
		target, err := s.pgLockedManagedPostgresPlacementTargetTx(ctx, tx, &app, mutation.Witness)
		if err != nil {
			return model.App{}, err
		}
		if !managedPostgresPlacementStateEqual(
			ManagedPostgresPlacementStateFromSpec(target.postgres), mutation.Expected,
		) {
			return model.App{}, ErrConflict
		}
		consumeFailover, err := managedPostgresIdlePlacementConsumesFailover(mutation.Expected, mutation.Desired)
		if err != nil {
			return model.App{}, err
		}
		if consumeFailover {
			sourceRuntime, err := s.pgGetRuntimeTx(ctx, tx, mutation.Expected.RuntimeID, true)
			if err != nil && !errors.Is(err, ErrNotFound) {
				return model.App{}, err
			}
			if err == nil && !strings.EqualFold(strings.TrimSpace(sourceRuntime.Status), model.RuntimeStatusOffline) {
				return model.App{}, ErrConflict
			}
		}

		if err := s.pgApplyManagedPostgresPlacementStateTx(ctx, tx, &app, target, mutation.Desired, time.Now().UTC()); err != nil {
			return model.App{}, err
		}
		if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
			return model.App{}, mapDBErr(err)
		}
		if err := tx.Commit(); err != nil {
			return model.App{}, fmt.Errorf("commit sync managed postgres placement transaction: %w", err)
		}
		normalizeAppStatusForRead(&app)
		if err := s.pgHydrateAppBackingServices(context.Background(), &app); err != nil {
			return model.App{}, err
		}
		return app, nil
	})
}

func validateManagedPostgresSwitchoverPlacementOperation(
	op model.Operation,
	mutation ManagedPostgresPlacementMutation,
) error {
	if op.Type != model.OperationTypeDatabaseSwitchover || !operationCanTransitionToCompleted(op) {
		return ErrConflict
	}
	if strings.TrimSpace(op.AppID) != mutation.Witness.AppID ||
		strings.TrimSpace(op.TenantID) != mutation.Witness.TenantID ||
		(strings.TrimSpace(op.ServiceID) != "" && strings.TrimSpace(op.ServiceID) != mutation.Witness.ServiceID) {
		return ErrNotFound
	}
	sourceRuntimeID := strings.TrimSpace(op.SourceRuntimeID)
	targetRuntimeID := strings.TrimSpace(op.TargetRuntimeID)
	if sourceRuntimeID == "" || targetRuntimeID == "" || sourceRuntimeID == targetRuntimeID ||
		mutation.Expected.RuntimeID != sourceRuntimeID ||
		mutation.Desired.RuntimeID != targetRuntimeID ||
		mutation.Witness.RuntimeID != targetRuntimeID ||
		mutation.Desired.FailoverTargetRuntimeID != sourceRuntimeID {
		return ErrConflict
	}
	return nil
}

func completeManagedPostgresSwitchoverOperationModel(
	op *model.Operation,
	app *model.App,
	manifestPath, message string,
	now time.Time,
) error {
	completionSpec := cloneAppSpec(&app.Spec)
	if completionSpec == nil {
		return ErrInvalidInput
	}
	op.DesiredSpec = completionSpec
	op.Status = model.OperationStatusCompleted
	op.UpdatedAt = now
	op.CompletedAt = &now
	op.ManifestPath = manifestPath
	op.ResultMessage = strings.TrimSpace(message)
	if op.StartedAt == nil {
		op.StartedAt = &now
	}
	return applyOperationToAppModel(app, op)
}

// CompleteManagedPostgresSwitchoverWithPlacement is the only switchover
// completion path that may persist RuntimeID/FailoverTargetRuntimeID/
// PrimaryNodeName. It rechecks the sole active operation, exact target, stale
// snapshot, and SQL-ready placement witness in the same transaction as both
// the desired-state write and the Completed transition.
func (s *Store) CompleteManagedPostgresSwitchoverWithPlacement(
	op model.Operation, manifestPath, message string,
	mutation ManagedPostgresPlacementMutation,
) (model.Operation, error) {
	if op.Type != model.OperationTypeDatabaseSwitchover {
		return model.Operation{}, ErrInvalidInput
	}
	return s.completeManagedPostgresPlacement(op, manifestPath, message, mutation)
}

func (s *Store) CompleteManagedPostgresReplicaRetirement(op model.Operation, message string, mutation ManagedPostgresPlacementMutation) (model.Operation, error) {
	if op.Type != model.OperationTypeDatabaseReplicaRetire {
		return model.Operation{}, ErrInvalidInput
	}
	return s.completeManagedPostgresPlacement(op, "", message, mutation)
}

func (s *Store) completeManagedPostgresPlacement(expected model.Operation, manifestPath, message string, mutation ManagedPostgresPlacementMutation) (model.Operation, error) {
	id := strings.TrimSpace(expected.ID)
	if id == "" {
		return model.Operation{}, ErrInvalidInput
	}
	mutation, err := normalizeManagedPostgresPlacementMutation(mutation)
	if err != nil {
		return model.Operation{}, err
	}
	return withTimeoutValue(s, 20*time.Second, func(ctx context.Context) (model.Operation, error) {

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return model.Operation{}, fmt.Errorf("begin complete managed postgres switchover placement transaction: %w", err)
		}
		defer tx.Rollback()

		op, err := s.pgGetOperationTx(ctx, tx, id, true)
		if err != nil {
			return model.Operation{}, mapDBErr(err)
		}
		if err := validateManagedPostgresPlacementCompletion(op, mutation, expected); err != nil {
			return model.Operation{}, err
		}
		app, err := s.pgGetAppTx(ctx, tx, op.AppID, true)
		if err != nil {
			return model.Operation{}, mapDBErr(err)
		}
		if isDeletedApp(app) || strings.TrimSpace(app.TenantID) != mutation.Witness.TenantID ||
			strings.TrimSpace(app.ProjectID) != mutation.Witness.ProjectID {
			return model.Operation{}, ErrNotFound
		}
		activeCount, err := s.pgCountActiveOperationsForManagedPostgresPlacementTargetTx(
			ctx, tx, mutation.Witness.AppID, mutation.Witness.ServiceID,
		)
		if err != nil {
			return model.Operation{}, err
		}
		if activeCount != 1 {
			return model.Operation{}, ErrConflict
		}
		target, err := s.pgLockedManagedPostgresPlacementTargetTx(ctx, tx, &app, mutation.Witness)
		if err != nil {
			return model.Operation{}, err
		}
		if !managedPostgresPlacementStateEqual(
			ManagedPostgresPlacementStateFromSpec(target.postgres), mutation.Expected,
		) {
			return model.Operation{}, ErrConflict
		}

		now := time.Now().UTC()
		if err := s.pgApplyManagedPostgresPlacementStateTx(ctx, tx, &app, target, mutation.Desired, now); err != nil {
			return model.Operation{}, err
		}
		if err := completeManagedPostgresSwitchoverOperationModel(&op, &app, manifestPath, message, now); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgUpdateOperationTx(ctx, tx, op); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgUpdateAppTx(ctx, tx, app); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgUpdateAppImageTrackingDeployedTx(ctx, tx, op, now); err != nil {
			return model.Operation{}, err
		}
		if err := s.pgSyncStableReleaseForCompletedDeployTx(ctx, tx, app, op, now); err != nil {
			return model.Operation{}, err
		}
		if err := tx.Commit(); err != nil {
			return model.Operation{}, fmt.Errorf("commit complete managed postgres switchover placement transaction: %w", err)
		}
		return op, nil
	})
}

type pgManagedPostgresPlacementPersistTarget struct {
	service  *model.BackingService
	postgres model.AppPostgresSpec
}

func (s *Store) pgCountActiveOperationsForManagedPostgresPlacementTargetTx(
	ctx context.Context,
	tx *sql.Tx,
	appID, serviceID string,
) (int, error) {
	var count int
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(1)
FROM fugue_operations
WHERE (app_id = $1 OR ($2 <> '' AND service_id = $2))
  AND status IN ($3, $4, $5)
`, strings.TrimSpace(appID), strings.TrimSpace(serviceID),
		model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count in-flight managed postgres placement operations: %w", err)
	}
	return count, nil
}

func replaceHydratedPlacementService(app *model.App, service model.BackingService) {
	if app == nil {
		return
	}
	for index := range app.BackingServices {
		if strings.TrimSpace(app.BackingServices[index].ID) == strings.TrimSpace(service.ID) {
			app.BackingServices[index] = cloneBackingService(service)
			return
		}
	}
	app.BackingServices = append(app.BackingServices, cloneBackingService(service))
}

func replaceHydratedPlacementBinding(app *model.App, binding model.ServiceBinding) {
	if app == nil {
		return
	}
	for index := range app.Bindings {
		if strings.TrimSpace(app.Bindings[index].ID) == strings.TrimSpace(binding.ID) {
			app.Bindings[index] = cloneServiceBinding(binding)
			return
		}
	}
	app.Bindings = append(app.Bindings, cloneServiceBinding(binding))
}

func (s *Store) pgLockedManagedPostgresPlacementTargetTx(
	ctx context.Context,
	tx *sql.Tx,
	app *model.App,
	witness ManagedPostgresPlacementWitness,
) (pgManagedPostgresPlacementPersistTarget, error) {
	if app == nil {
		return pgManagedPostgresPlacementPersistTarget{}, ErrInvalidInput
	}

	bindingCount := 0
	if witness.ServiceID != "" {
		service, err := s.pgGetBackingServiceTx(ctx, tx, witness.ServiceID, true)
		if err != nil {
			return pgManagedPostgresPlacementPersistTarget{}, mapDBErr(err)
		}
		binding, found, err := s.pgGetServiceBindingByAppAndServiceTx(ctx, tx, witness.AppID, witness.ServiceID)
		if err != nil {
			return pgManagedPostgresPlacementPersistTarget{}, mapDBErr(err)
		}
		if !found {
			return pgManagedPostgresPlacementPersistTarget{}, ErrNotFound
		}
		bindingCount, err = s.pgCountBindingsForServiceTx(ctx, tx, witness.ServiceID)
		if err != nil {
			return pgManagedPostgresPlacementPersistTarget{}, err
		}
		replaceHydratedPlacementService(app, service)
		replaceHydratedPlacementBinding(app, binding)
	}

	target, err := ManagedPostgresOperationTargetForApp(*app, witness.ServiceID)
	if err != nil {
		return pgManagedPostgresPlacementPersistTarget{}, err
	}
	if err := validateManagedPostgresPlacementIdentity(*app, target, witness, bindingCount); err != nil {
		return pgManagedPostgresPlacementPersistTarget{}, err
	}
	if target == nil {
		return pgManagedPostgresPlacementPersistTarget{}, ErrNotFound
	}

	if witness.ServiceID == "" {
		if app.Spec.Postgres == nil {
			return pgManagedPostgresPlacementPersistTarget{}, ErrNotFound
		}
		return pgManagedPostgresPlacementPersistTarget{
			postgres: *model.CloneAppPostgresSpec(app.Spec.Postgres),
		}, nil
	}
	for index := range app.BackingServices {
		service := &app.BackingServices[index]
		if strings.TrimSpace(service.ID) != witness.ServiceID {
			continue
		}
		if service.Spec.Postgres == nil {
			return pgManagedPostgresPlacementPersistTarget{}, ErrNotFound
		}
		return pgManagedPostgresPlacementPersistTarget{
			service:  service,
			postgres: *model.CloneAppPostgresSpec(service.Spec.Postgres),
		}, nil
	}
	return pgManagedPostgresPlacementPersistTarget{}, ErrNotFound
}

func (s *Store) pgApplyManagedPostgresPlacementStateTx(
	ctx context.Context,
	tx *sql.Tx,
	app *model.App,
	target pgManagedPostgresPlacementPersistTarget,
	desired ManagedPostgresPlacementState,
	now time.Time,
) error {
	postgres := *model.CloneAppPostgresSpec(&target.postgres)
	applyManagedPostgresPlacementState(&postgres, desired)
	if target.service != nil {
		service := cloneBackingService(*target.service)
		if strings.TrimSpace(target.postgres.RuntimeID) != strings.TrimSpace(postgres.RuntimeID) {
			service.CurrentRuntimeStartedAt = nil
			service.CurrentRuntimeReadyAt = nil
		}
		service.Spec.Postgres = &postgres
		service.UpdatedAt = now
		if err := s.pgUpdateBackingServiceTx(ctx, tx, service); err != nil {
			return err
		}
		replaceHydratedPlacementService(app, service)
	} else {
		app.Spec.Postgres = &postgres
	}
	app.UpdatedAt = now
	return nil
}
