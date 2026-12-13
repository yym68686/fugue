package api

import (
	"testing"

	"fugue/internal/runtime"
)

func TestAutomaticSizingWaitsForCurrentRelease(t *testing.T) {
	present, one := true, 1
	var entry managedAppStatusCacheEntry
	entry.Managed.Status = runtime.ManagedAppStatus{CurrentReleaseKey: "existing", Phase: runtime.ManagedAppPhaseReady}
	entry.Evidence = managedAppRuntimeEvidence{ManagedGeneration: 5, ManagedObservedGeneration: 5, DeploymentUID: "deploy", DeploymentReleaseKey: "existing", ImagePresent: &present, PhysicalDesiredReplicas: &one, DeploymentGeneration: 4, DeploymentObservedGeneration: 4, DeploymentReplicas: 1, DeploymentUpdatedReplicas: 1, DeploymentReadyReplicas: 1, DeploymentAvailableReplicas: 1}
	if !automaticSizingReleaseReady(1, entry) {
		t.Fatal("current, healthy release was suppressed")
	}
	for _, mutate := range []func(*managedAppStatusCacheEntry){
		func(e *managedAppStatusCacheEntry) { e.Managed.Status.PendingReleaseKey = "candidate" },
		func(e *managedAppStatusCacheEntry) { e.Managed.Status.Phase = runtime.ManagedAppPhaseError },
		func(e *managedAppStatusCacheEntry) { e.Evidence.DeploymentReleaseKey = "other" },
		func(e *managedAppStatusCacheEntry) { e.Evidence.DeploymentUID = "" },
		func(e *managedAppStatusCacheEntry) { e.Evidence.ManagedObservedGeneration-- },
	} {
		blocked := entry
		mutate(&blocked)
		if automaticSizingReleaseReady(1, blocked) {
			t.Fatalf("accepted stale or conflicting release %+v", blocked.Managed.Status)
		}
	}
}

func TestAutomaticSizingRequiresOneCompleteCohort(t *testing.T) {
	present, absent, one := true, false, 1
	ready := managedAppRuntimeEvidence{ImagePresent: &present, PhysicalDesiredReplicas: &one, DeploymentGeneration: 2, DeploymentObservedGeneration: 2, DeploymentReplicas: 1, DeploymentUpdatedReplicas: 1, DeploymentReadyReplicas: 1, DeploymentAvailableReplicas: 1}
	for _, mutate := range []func(*managedAppRuntimeEvidence){
		func(e *managedAppRuntimeEvidence) { e.DeploymentReplicas++ },
		func(e *managedAppRuntimeEvidence) { e.DeploymentUpdatedReplicas = 0 },
		func(e *managedAppRuntimeEvidence) { e.DeploymentAvailableReplicas = 0 },
		func(e *managedAppRuntimeEvidence) { e.DeploymentObservedGeneration-- },
		func(e *managedAppRuntimeEvidence) { e.ImagePresent = &absent },
		func(e *managedAppRuntimeEvidence) { e.InvariantViolations = []string{"identity_mismatch"} },
	} {
		blocked := ready
		mutate(&blocked)
		if automaticSizingCohortReady(1, blocked) || !automaticSizingCohortReady(1, ready) || automaticSizingCohortReady(0, ready) {
			t.Fatalf("blocked=%+v", blocked)
		}
	}
}
