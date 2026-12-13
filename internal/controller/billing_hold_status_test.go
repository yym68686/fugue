package controller

import (
	"fugue/internal/model"
	"fugue/internal/runtime"
	"testing"
)

func TestBillingHoldStatusUsesConfirmedStop(t *testing.T) {
	old := runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 2, DesiredReplicas: 2, ObservedGeneration: 41}
	pending := billingHoldStatus(old, model.BillingWorkloadPausing)
	if pending.Phase != "Pausing" || pending.ReadyReplicas != 2 || pending.DesiredReplicas != 0 {
		t.Fatal(pending)
	}
	paused := billingHoldStatus(pending, model.BillingWorkloadPaused)
	if paused.Phase != "PausedForBilling" || paused.ReadyReplicas != 0 || paused.DesiredReplicas != 0 || paused.ObservedGeneration != 41 || !managedAppStatusEquivalent(paused, billingHoldStatus(paused, model.BillingWorkloadPaused)) {
		t.Fatal(paused)
	}
}
