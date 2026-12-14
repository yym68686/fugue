package api

import (
	"fugue/internal/model"
	"testing"
)

func TestEdgeBillingPauseNeverUsesHistoricalReady(t *testing.T) {
	for _, phase := range []string{"pausing", "paused_for_billing", "pausing_for_access", "paused_for_access", "unknown"} {
		observed := &model.AppObservedStatus{Phase: phase, Message: "hold"}
		want := model.EdgeRouteStatusDisabled
		if phase == "unknown" {
			observed.Reason = "runtime_control_unknown"
			want = model.EdgeRouteStatusUnavailable
		}
		app := model.App{Spec: model.AppSpec{Replicas: 1}, Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1}, ObservedStatus: observed}
		if got, reason := edgeRouteStatus(app, "runtime", true); got != want || reason != "hold" {
			t.Fatalf("phase=%s status=%s reason=%s", phase, got, reason)
		}
	}
}
