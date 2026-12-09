package releasetraffic

import (
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestTrafficPlannerFailsClosedToStableWhenCandidateUnavailable(t *testing.T) {
	t.Parallel()

	binding := model.EdgeRouteBinding{
		AppID:       "app_demo",
		TenantID:    "tenant_demo",
		Hostname:    "demo.example.test",
		Status:      model.EdgeRouteStatusActive,
		UpstreamURL: "http://stable.internal:8080",
	}
	stable := model.AppRelease{ID: "rel_stable", AppID: binding.AppID, Role: model.AppReleaseRoleStable, UpstreamURL: "http://stable.internal:8080", Status: model.AppReleaseStatusServing}
	candidate := model.AppRelease{ID: "rel_candidate", AppID: binding.AppID, Role: model.AppReleaseRoleCandidate, Status: model.AppReleaseStatusCreating}
	policy := model.AppTrafficPolicy{AppID: binding.AppID, Mode: model.AppTrafficModeCanary, StableReleaseID: stable.ID, CandidateReleaseID: candidate.ID, StableWeight: 95, CandidateWeight: 5}

	planned := PlanAppReleaseTraffic(binding, map[string]model.AppTrafficPolicy{binding.AppID: policy}, AppReleaseByID([]model.AppRelease{stable, candidate}))
	testkit.Requiref(t, len(planned.Binding.Upstreams) == 2, "expected stable and candidate upstreams, got %+v", planned.Binding.Upstreams)
	testkit.Requiref(t, !(planned.Binding.Upstreams[0].Weight != 100 || planned.Binding.Upstreams[0].Status != model.EdgeRouteStatusActive), "expected stable fail-closed to 100 active, got %+v", planned.Binding.Upstreams[0])
	testkit.Requiref(t, !(planned.Binding.Upstreams[1].Weight != 0 || planned.Binding.Upstreams[1].Status != model.EdgeRouteStatusUnavailable), "expected candidate unavailable with zero weight, got %+v", planned.Binding.Upstreams[1])
	testkit.Requiref(t, strings.Contains(planned.StatusReason, "not ready"), "expected not ready reason, got %q", planned.StatusReason)
}
