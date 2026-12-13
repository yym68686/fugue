package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/pgimage"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

// The controller's existing leader lease owns recovery. Claiming and registering
// a normal worker share a mutex with recovery, so a live worker can never be
// mistaken for an orphan between its DB claim and goroutine launch.
func (s *Service) recoverManagedAttempts(ctx context.Context) error {
	if !s.Config.KubectlApply {
		return nil
	}
	operations, err := s.Store.ListActiveOperations()
	if err != nil {
		return err
	}
	for _, op := range operations {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch operationexecution.OnInterruption(op) {
		case operationexecution.Resume:
			if err := s.resumeManagedAttempt(ctx, op); err != nil && s.Logger != nil {
				s.Logger.Printf("operation %s recovery remains pending: %v", op.ID, err)
			}
			continue
		case operationexecution.Observe:
		// Only a verified observation can complete this deploy before startup replay.
		default:
			continue
		}
		release, acquired := s.operationQueue.ReserveRecovery(op.ID)
		if !acquired {
			continue
		}
		call, cancel := context.WithTimeout(ctx, 15*time.Second)
		recovered, err := s.recoverCompletedManagedDeploy(call, op)
		cancel()
		release()
		if err != nil {
			if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) {
				continue
			}
			return fmt.Errorf("observe interrupted deployment %s: %w", op.ID, err)
		}
		if recovered && s.Logger != nil {
			s.Logger.Printf("operation %s recovered_completed from verified runtime; no rollout replayed", op.ID)
		}
	}
	return nil
}

var errOperationObservationUnavailable = errors.New("operation observation unavailable")

// A failed read, lost ownership or uncertain mutation never proves failure.
// Deadlines on ordinary work still belong to the executor's timeout policy.
func managedAttemptOutcome(op model.Operation, err error) operationexecution.Recovery {
	path := operationexecution.OnInterruption(op)
	switch {
	case path == operationexecution.Blocked, errors.Is(err, errOperationNoLongerActive):
		return operationexecution.Blocked
	case err == nil:
		// Only the executor can attest completion. The classifier never
		// writes a terminal result or treats a timeout as success.
		return operationexecution.Complete
	case errors.Is(err, errOperationObservationUnavailable), errors.Is(err, errStorageUnmountUnsettled), errors.Is(err, errAppRequestResizeUnsettled),
		errors.Is(err, errPostgresSourceRetirementUnsettled), errors.Is(err, errPostgresReplicaRetirementUnsettled), errors.Is(err, errPostgresImageMigrationUnsettled), errors.Is(err, errManagedPostgresResizeUnsettled):
		return operationexecution.Observe
	case errors.Is(err, context.Canceled), errors.Is(err, errManagedPostgresLifecycleOwnershipUnknown), errors.Is(err, errRegistryGCRunning):
		if path == operationexecution.Resume {
			return path
		}
		return operationexecution.Requeue
	case errors.Is(err, context.DeadlineExceeded) && path == operationexecution.Resume:
		return operationexecution.Observe
	default:
		return operationexecution.Fail
	}
}

func (s *Service) resumeManagedAttempt(ctx context.Context, op model.Operation) error {
	release, ok := s.operationQueue.ReserveRecovery(op.ID)
	if !ok {
		return nil
	}
	defer release()
	call, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	// A worker may have finished between the scan and reservation.
	current, err := s.Store.GetOperation(op.ID)
	if err != nil {
		return err
	}
	if !operationexecution.OwnsAttempt(op, current) {
		return nil
	}
	op = current
	app, err := s.Store.GetApp(op.AppID)
	if err != nil {
		return err
	}
	if err := s.authorizeOperationStart(call, op, app); err != nil {
		return err
	}
	call = context.WithValue(call, schedulingOperationKey{}, op.ID)
	return s.finishManagedAttempt(call, op, s.executeJournaledMutation(call, op, app))
}

// The initial worker and recovery observer use the same journal-aware executors.
func (s *Service) executeJournaledMutation(ctx context.Context, op model.Operation, app model.App) error {
	switch op.Type {
	case model.OperationTypeAppStorageUnmount:
		return s.executeAppStorageUnmount(ctx, op, app)
	case model.OperationTypeAppCPUResize, model.OperationTypeAppMemoryResize, model.OperationTypeAppMemoryLimitResize:
		return s.executeAppRequestResize(ctx, op, app)
	case model.OperationTypeDatabaseResize:
		return s.executeManagedDatabaseResizeOperation(ctx, op, app)
	case model.OperationTypeDatabaseSourceRetire:
		return s.executePostgresSourceRetirement(ctx, op, app)
	case model.OperationTypeDatabaseReplicaRetire:
		return s.executePostgresReplicaRetirement(ctx, op, app)
	case pgimage.OperationType:
		return s.executePostgresImageMigration(ctx, op, app)
	default:
		return errOperationObservationUnavailable
	}
}

func (s *Service) recoverCompletedManagedDeploy(ctx context.Context, op model.Operation) (bool, error) {
	current, err := s.Store.GetApp(op.AppID)
	if err != nil {
		return false, err
	}
	// Revision/canary promotion and stateful migrations have additional evidence
	// gates; they resume through their established recovery mechanisms.
	if model.AppSafeZeroDowntimeRolloutEnabled(current.Spec) || model.AppSafeZeroDowntimeRolloutEnabled(*op.DesiredSpec) ||
		op.DesiredSpec.Postgres != nil || op.DesiredSpec.PersistentStorage != nil || op.DesiredSpec.Workspace != nil || op.DesiredSpec.Replicas <= 0 {
		return false, nil
	}
	merged, err := store.RebasedManagedDeploy(op, current)
	if err != nil {
		return false, err
	}
	desired := current
	desired.Spec = *merged.DesiredSpec
	source := model.AppBuildSource(current)
	if merged.DesiredSource != nil {
		source = model.CloneAppSource(merged.DesiredSource)
	}
	origin := model.AppOriginSource(current)
	if merged.DesiredOriginSource != nil {
		origin = model.CloneAppSource(merged.DesiredOriginSource)
	}
	model.SetAppSourceState(&desired, origin, source)
	desired, _ = s.normalizeManagedAppRuntimeImageRefs(desired)
	desired, err = store.OverlayDesiredManagedPostgres(desired)
	if err != nil {
		return false, err
	}
	client, err := s.kubeClient()
	if err != nil {
		return false, err
	}
	managed, found, err := client.getManagedApp(ctx, runtime.NamespaceForTenant(desired.TenantID), runtime.ManagedAppResourceName(desired))
	if err != nil || !found {
		return false, err
	}
	base, err := s.managedSchedulingConstraints(desired.Spec.RuntimeID)
	if err != nil {
		return false, err
	}
	scheduling := managed.Spec.Scheduling
	if !desiredStringMapSubset(scheduling.NodeSelector, base.NodeSelector) {
		return false, nil
	}
	desired = s.appWithResolvedLaunchOverride(ctx, desired)
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(merged, current, desired)
	completionSpec := cloneControllerAppSpec(merged.DesiredSpec)
	completionSpec.Image = desired.Spec.Image
	desired = s.Renderer.PrepareApp(desired)
	ready, err := s.observeRecoveredDeployment(ctx, desired, scheduling)
	if err != nil || !ready {
		return false, err
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	completed, err := s.Store.CompleteManagedOperationGuarded(op, &current, op.ManifestPath, "deployment completion recovered from verified runtime; no rollout replayed", completionSpec, model.AppBuildSource(desired), model.AppOriginSource(desired))
	if err != nil {
		return false, err
	}
	s.completeReleaseAttemptForOperation(completed, desired, "deployment completion recovered from verified runtime")
	s.logOperationAppEvent("completed", "info", completed, desired, "deployment completion recovered from verified runtime", map[string]any{"recovered_without_rollout": true})
	return true, nil
}

// Read runtime facts only. In particular, never call the ordinary apply/rollback
// paths or repair a workload to make it match the stored observation.
func (s *Service) observeRecoveredDeployment(ctx context.Context, app model.App, scheduling runtime.SchedulingConstraints) (bool, error) {
	client, err := s.kubeClient()
	if err != nil {
		return false, err
	}
	namespace, name := runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeAppResourceName(app)
	managed, found, err := client.getManagedApp(ctx, namespace, runtime.ManagedAppResourceName(app))
	if err != nil || !found {
		return false, err
	}
	if managed.Spec.AppID != app.ID || managed.Spec.TenantID != app.TenantID || strings.TrimSpace(managed.Metadata.DeletionTimestamp) != "" ||
		runtime.ManagedAppSpecHash(managed.Spec) != expectedManagedAppSpecHash(app, scheduling) {
		return false, nil
	}
	deployment, found, err := client.getDeployment(ctx, namespace, name)
	if err != nil {
		return false, err
	}
	expected, hasExpected := s.expectedManagedAppDeployment(app, scheduling)
	if !hasExpected {
		return false, nil
	}
	ready, _, err := deploymentRolloutReady(deployment, found, app.Spec.Replicas, name, s.expectedManagedAppReleaseKey(app, scheduling), app.Spec.Image)
	if err != nil || !ready {
		return false, err
	}
	if ready, _ = deploymentSchedulingReadyForRollout(deployment, app.Spec, scheduling); !ready {
		return false, nil
	}
	if ready, _ = deploymentRolloutPolicyReady(deployment, found, expected); !ready {
		return false, nil
	}
	if ready, _, err = deploymentReadyPodsMatchTemplate(ctx, client, namespace, app, deployment, app.Spec.Replicas); err != nil || !ready {
		return false, err
	}
	if len(app.BackingServices) > 0 {
		placements, e := s.managedPostgresPlacements(ctx, app)
		if e != nil {
			return false, e
		}
		backing := runtime.ManagedBackingServiceDeploymentsWithPlacements(app, scheduling, placements)
		if len(backing) > 0 {
			if ready, _, _, err = s.managedBackingServicesRolloutReady(ctx, client, namespace, app, backing); err != nil || !ready {
				return false, err
			}
		}
	}
	// Recheck the immutable spec and Kubernetes UID/version after observations.
	// A config rollout or concurrent replacement invalidates this evidence.
	latest, found, err := client.getManagedApp(ctx, namespace, runtime.ManagedAppResourceName(app))
	if err != nil || !found {
		return false, err
	}
	if !reflect.DeepEqual(latest.Spec, managed.Spec) || latest.Metadata.UID != managed.Metadata.UID || latest.Metadata.Generation != managed.Metadata.Generation {
		return false, nil
	}
	return true, nil
}
