package runtime

import (
	"fugue/internal/model"
	"testing"
	"time"
)

func TestObservedTenantAccessHoldSeparatesPendingFromConfirmedStop(t *testing.T) {
	app := model.App{Spec: model.AppSpec{Replicas: 2}}
	now := time.Now().UTC()
	zero, one, two := 0, 1, 2
	managed := ManagedAppObject{
		Metadata: ManagedAppMeta{Generation: 3},
		Status:   ManagedAppStatus{Phase: ManagedAppPhasePausedForAccess, DesiredReplicas: 0, ReadyReplicas: 0, ObservedGeneration: 3},
	}
	tests := []struct {
		name       string
		evidence   AppRuntimeObservation
		wantPhase  string
		wantTarget int
		wantFresh  bool
	}{
		{
			name:       "runtime still has replicas",
			evidence:   AppRuntimeObservation{ManagedApp: managed, Found: true, Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster", TenantAccessHeld: true, PhysicalReplicas: &one, PhysicalDesiredReplicas: &two},
			wantPhase:  "pausing_for_access",
			wantTarget: 0,
			wantFresh:  true,
		},
		{
			name:       "runtime and endpoints stopped",
			evidence:   AppRuntimeObservation{ManagedApp: managed, Found: true, Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster", TenantAccessHeld: true, PhysicalReplicas: &zero, PhysicalDesiredReplicas: &zero, EndpointReady: boolPointer(false)},
			wantPhase:  "paused_for_access",
			wantTarget: 0,
			wantFresh:  true,
		},
		{
			name:       "endpoint remains ready after Deployment scale down",
			evidence:   AppRuntimeObservation{Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster", TenantAccessHeld: true, PhysicalReplicas: &zero, PhysicalDesiredReplicas: &zero, EndpointReady: boolPointer(true)},
			wantPhase:  "pausing_for_access",
			wantTarget: 0,
			wantFresh:  true,
		},
		{
			name:      "controller still observes a retained Service",
			evidence:  AppRuntimeObservation{ManagedApp: ManagedAppObject{Status: ManagedAppStatus{Phase: ManagedAppPhasePausingForAccess}}, Found: true, Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster", TenantAccessHeld: true, PhysicalReplicas: &zero, PhysicalDesiredReplicas: &zero, EndpointReady: boolPointer(false)},
			wantPhase: "pausing_for_access", wantFresh: true,
		},
		{
			name:       "no ManagedApp in a complete inventory",
			evidence:   AppRuntimeObservation{Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster", TenantAccessHeld: true, PhysicalReplicas: &zero, PhysicalDesiredReplicas: &zero},
			wantPhase:  "pausing_for_access",
			wantTarget: 0,
			wantFresh:  true,
		},
		{
			name:       "runtime observation pending",
			evidence:   AppRuntimeObservation{TenantAccessHeld: true},
			wantPhase:  "pausing_for_access",
			wantTarget: 0,
			wantFresh:  false,
		},
		{
			name:       "control state could not be verified",
			evidence:   AppRuntimeObservation{TenantAccessHeld: true, RuntimeControlReadFailed: true},
			wantPhase:  "unknown",
			wantTarget: 2,
			wantFresh:  false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := CalculateAppObservedStatus(app, test.evidence)
			if got.Phase != test.wantPhase || got.DesiredReplicas != test.wantTarget || got.Fresh != test.wantFresh {
				t.Fatalf("phase/intent/freshness = %s/%d/%t, want %s/%d/%t: %+v", got.Phase, got.DesiredReplicas, got.Fresh, test.wantPhase, test.wantTarget, test.wantFresh, got)
			}
			if app.Spec.Replicas != 2 {
				t.Fatalf("tenant access hold mutated saved replicas to %d", app.Spec.Replicas)
			}
		})
	}
}

func TestObservedTenantAccessHoldTakesPriorityAndBillingReasonReturnsAfterRelease(t *testing.T) {
	app := model.App{Spec: model.AppSpec{Replicas: 1}}
	now := time.Now().UTC()
	zero := 0
	got := CalculateAppObservedStatus(app, AppRuntimeObservation{
		Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster",
		TenantAccessHeld: true, BillingPausePhase: model.BillingWorkloadPaused, Found: true, ManagedApp: ManagedAppObject{Status: ManagedAppStatus{Phase: ManagedAppPhasePausedForAccess}},
		PhysicalReplicas: &zero, PhysicalDesiredReplicas: &zero, EndpointReady: boolPointer(false),
	})
	if got.Phase != "paused_for_access" || got.DesiredReplicas != 0 {
		t.Fatalf("tenant access hold should be reported while it remains active: %+v", got)
	}
	got = CalculateAppObservedStatus(app, AppRuntimeObservation{
		Complete: true, Fresh: true, ObservedAt: now, ClusterID: "cluster",
		BillingPausePhase: model.BillingWorkloadPaused,
		PhysicalReplicas:  &zero, PhysicalDesiredReplicas: &zero, EndpointReady: boolPointer(false),
	})
	if got.Phase != "paused_for_billing" || got.DesiredReplicas != 0 {
		t.Fatalf("billing hold should remain visible after tenant access is restored: %+v", got)
	}
}
