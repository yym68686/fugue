package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppContinuityKeepsExplicitLatencyHistoryInQueuedIntent(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Latency History")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	runtime, _, err := s.CreateRuntime(tenant.ID, "worker", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "example/service:stable", RuntimeID: runtime.ID, Replicas: 1, Ports: []int{8080}})
	mustNoErr(t, err)
	server := NewServer(s, auth.New(s, "bootstrap-fixture"), nil, ServerConfig{})
	for _, seconds := range []int{1800, 300, 3601} {
		request := map[string]any{"zero_downtime": map[string]any{"enabled": true, "mode": "safe", "strategy": "stable_candidate", "gate": map[string]any{"window_seconds": 600, "latency_comparison_window_seconds": seconds, "latency_cohort_model": true, "min_candidate_requests": 20, "max_5xx_rate": .01}}}
		rec := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/continuity", "bootstrap-fixture", request)
		if seconds != 1800 {
			mustStatus(t, rec, http.StatusBadRequest)
			continue
		}
		mustStatus(t, rec, http.StatusAccepted)
		var response struct {
			Operation    model.Operation              `json:"operation"`
			ZeroDowntime *model.AppZeroDowntimePolicy `json:"zero_downtime"`
		}
		mustDecodeJSON(t, rec, &response)
		op, err := s.GetOperation(response.Operation.ID)
		mustNoErr(t, err)
		gate := op.DesiredSpec.Continuity.ZeroDowntime.Gate
		testkit.Requiref(t, !(!gate.LatencyCohortModel || !response.ZeroDowntime.Gate.LatencyCohortModel || gate.LatencyComparisonWindowSeconds != 1800 || gate.WindowSeconds != 600 || gate.MinCandidateRequests != 20 || gate.Max5xxRate != .01 || response.ZeroDowntime.Gate.LatencyComparisonWindowSeconds != 1800), "policy lost or gates changed: %+v", gate)
		current, err := s.GetApp(app.ID)
		mustNoErr(t, err)
		testkit.Require(t, !(current.Spec.Continuity != nil || current.Spec.Image != app.Spec.Image), "queueing intent rewrote serving app")
	}
}
