package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

const failedManagedAppRestoreTimeout = time.Minute

func isRightSizingDeployOperation(op model.Operation) bool {
	if op.Type != model.OperationTypeDeploy ||
		strings.TrimSpace(op.RequestedByType) != model.ActorTypeSystem {
		return false
	}
	switch strings.TrimSpace(op.RequestedByID) {
	case model.OperationRequestedByRightSizing, model.OperationRequestedByRightSizingDownscale:
		return true
	default:
		return false
	}
}

func (s *Service) refuseRightSizingDowntimeIfNeeded(ctx context.Context, op model.Operation, app model.App, scheduling runtime.SchedulingConstraints, postgresPlacements map[string][]runtime.SchedulingConstraints) error {
	if !isRightSizingDeployOperation(op) {
		return nil
	}
	if model.AppAutomaticResizeRequiresInPlace(app.Spec) {
		return fmt.Errorf("right-sizing deploy refused: persistent single-writer storage requires in-place resource changes")
	}
	prepared := s.Renderer.PrepareApp(app)
	childObjects := s.Renderer.BuildManagedAppChildObjectsWithPlacements(prepared, scheduling, postgresPlacements, nil)
	deployment := firstManagedAppDeploymentObject(childObjects, runtime.RuntimeAppResourceName(prepared))
	decision := rightSizingDeploymentDowntimeDecision(prepared, deployment)
	if !decision.refused {
		return nil
	}
	message := "right-sizing deploy refused because it would require downtime for a serving app"
	attrs := map[string]any{
		"decision":         "downtime_refused",
		"operation_id":     op.ID,
		"requested_by_id":  strings.TrimSpace(op.RequestedByID),
		"strategy":         decision.strategy,
		"downtime_class":   decision.downtimeClass,
		"reason":           decision.reason,
		"rollout_mode":     decision.rolloutMode,
		"rollout_intent":   strings.TrimSpace(prepared.Spec.RolloutIntent),
		"cluster_service":  model.AppHasClusterService(prepared.Spec),
		"public_app":       model.AppExposesPublicService(prepared.Spec),
		"desired_replicas": prepared.Spec.Replicas,
	}
	s.logOperationAppEvent("blocked", "warning", op, prepared, message, attrs)
	s.logControllerAppEvent(ctx, "right_sizing_decision", "warning", prepared, message, attrs)
	return fmt.Errorf("%s", message)
}

func failedManagedAppRolloutNeedsRestore(op model.Operation, previous model.App) bool {
	if previous.Spec.Replicas <= 0 || !(model.AppHasClusterService(previous.Spec) || model.AppUsesExclusiveStorageWriter(previous.Spec)) {
		return false
	}
	return op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate
}

// restoreFailedManagedAppRollout puts the durable last-known-good release back
// into Kubernetes before a failed deploy or migration is marked terminal.
// Without this restore, a pending Deployment template can become serving later
// even though the operation failed and the durable AppSpec was not committed.
func (s *Service) restoreFailedManagedAppRollout(
	ctx context.Context,
	op model.Operation,
	previous model.App,
	scheduling runtime.SchedulingConstraints,
	cause error,
) error {
	if s.restoreFailedManagedAppSpec != nil {
		return s.restoreFailedManagedAppSpec(ctx, op, previous, scheduling, cause)
	}
	if !s.Config.KubectlApply || !failedManagedAppRolloutNeedsRestore(op, previous) {
		return nil
	}
	timeout := failedManagedAppRestoreTimeout
	if model.AppUsesExclusiveStorageWriter(previous.Spec) {
		timeout = s.Config.ManagedAppRolloutTimeout
		if timeout <= 0 {
			timeout = config.DefaultManagedAppRolloutTimeout
		}
	}
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	restoreCtx = withManagedAppApplySource(restoreCtx, managedAppApplySourceOperation, op.ID)
	appliedPrevious, err := s.applyManagedAppDesiredStateResult(restoreCtx, previous, scheduling)
	if err != nil {
		return fmt.Errorf("restore previous desired state after managed app rollout failure: %w", err)
	}
	result := s.waitForManagedAppRolloutResultWithScheduling(restoreCtx, appliedPrevious, op.ID, scheduling)
	if err := result.Error(); err != nil {
		return fmt.Errorf("wait for previous desired state after managed app rollout failure: %w", err)
	}
	if s.Logger != nil {
		s.Logger.Printf(
			"restored previous managed app desired state after rollout failure app=%s operation=%s cause=%v",
			previous.ID,
			op.ID,
			cause,
		)
	}
	return nil
}

type rightSizingDowntimeDecision struct {
	refused       bool
	strategy      string
	downtimeClass string
	reason        string
	rolloutMode   string
}

func rightSizingDeploymentDowntimeDecision(app model.App, deployment map[string]any) rightSizingDowntimeDecision {
	out := rightSizingDowntimeDecision{
		strategy: deploymentStrategyTypeFromObject(deployment),
	}
	annotations := objectStringMapValue(nestedObjectValue(deployment, "metadata", "annotations"))
	out.downtimeClass = strings.TrimSpace(annotations["fugue.io/downtime-class"])
	out.reason = strings.TrimSpace(annotations["fugue.io/rollout-reason"])
	out.rolloutMode = strings.TrimSpace(annotations["fugue.io/rollout-mode"])
	out.refused = app.Spec.Replicas > 0 &&
		model.AppHasClusterService(app.Spec) &&
		strings.EqualFold(strings.TrimSpace(out.strategy), "Recreate") &&
		strings.EqualFold(strings.TrimSpace(out.downtimeClass), "downtime-required")
	return out
}
