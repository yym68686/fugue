package runtime

import (
	"fugue/internal/model"
	"testing"
	"time"
)

func TestObservedBillingPausePreservesConfigurationAndEvidence(t *testing.T) {
	app := model.App{Spec: model.AppSpec{Replicas: 2}}
	zero, one := 0, 1
	for _, test := range []struct {
		phase    string
		replicas *int
		failed   bool
		want     string
		target   int
	}{
		{model.BillingWorkloadPausing, &one, false, "pausing", 0},
		{model.BillingWorkloadPaused, &one, false, "pausing", 0},
		{model.BillingWorkloadPaused, &zero, false, "paused_for_billing", 0},
		{"", &zero, true, "unknown", 2},
		{"", &zero, false, "unavailable", 2},
	} {
		got := CalculateAppObservedStatus(app, AppRuntimeObservation{Complete: true, Fresh: true, ObservedAt: time.Now(), ClusterID: "local", PhysicalReplicas: test.replicas, BillingPausePhase: test.phase, RuntimeControlReadFailed: test.failed})
		if got.Phase != test.want || got.DesiredReplicas != test.target || app.Spec.Replicas != 2 || got.ServingReleaseID != "" || (!test.failed && (got.PhysicalReplicas == nil || *got.PhysicalReplicas != *test.replicas)) {
			t.Fatalf("%+v: %+v", test, got)
		}
	}
}
