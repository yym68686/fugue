package api

import (
	"context"
	"time"

	"fugue/internal/api/internal/appobservation"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

// A sizing pass uses one inventory. Avoid creating a new operation to discover
// a billing hold, missing image or a rollout that has not converged yet.
func (s *Server) automaticSizingCandidates(ctx context.Context, apps []model.App) ([]model.App, error) {
	snapshot, err := s.refreshManagedAppStatuses(ctx)
	if err != nil {
		return nil, err
	}
	controls, err := s.store.AppRuntimeControlStates(ctx, apps)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	candidates := make([]model.App, 0, len(apps))
	for i := range apps {
		app := apps[i]
		control, found := controls[app.ID]
		if !found || control.Held() || app.Spec.Replicas <= 0 {
			continue
		}
		entry := snapshot.App(app.ID)
		if !entry.OK || !entry.Found || !appobservation.TimestampFresh(entry.RefreshedAt, now) || entry.Evidence.AppObservationKey != managedAppRuntimeEvidenceObservationKey(app) {
			continue
		}
		if !automaticSizingReleaseReady(app.Spec.Replicas, entry) {
			continue
		}
		candidates = append(candidates, app)
	}
	return candidates, nil
}

// A healthy old ReplicaSet must not admit another automatic operation while a
// candidate is pending. The controller updates the current key on promotion.
func automaticSizingReleaseReady(desired int, entry managedAppStatusCacheEntry) bool {
	status, e := entry.Managed.Status, entry.Evidence
	if status.Phase != runtime.ManagedAppPhaseReady || status.PendingReleaseKey != "" ||
		status.CurrentReleaseKey == "" || status.CurrentReleaseKey != e.DeploymentReleaseKey ||
		e.DeploymentUID == "" || e.ManagedGeneration <= 0 || e.ManagedObservedGeneration < e.ManagedGeneration {
		return false
	}
	return automaticSizingCohortReady(desired, e)
}

func automaticSizingCohortReady(desired int, e managedAppRuntimeEvidence) bool {
	return desired > 0 && len(e.InvariantViolations) == 0 && e.ImagePresent != nil && *e.ImagePresent &&
		e.PhysicalDesiredReplicas != nil && *e.PhysicalDesiredReplicas == desired &&
		e.DeploymentGeneration > 0 && e.DeploymentObservedGeneration >= e.DeploymentGeneration &&
		e.DeploymentReplicas == desired && e.DeploymentUpdatedReplicas == desired &&
		e.DeploymentReadyReplicas == desired && e.DeploymentAvailableReplicas == desired
}
