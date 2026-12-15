package controller

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/releaseflow"
	"fugue/internal/testkit"
	"testing"
)

func TestCanarySmallSampleRemainsInconclusiveUnlessAbsoluteGateFails(t *testing.T) {
	for _, hardFailure := range []bool{false, true} {
		policy := model.AppReleaseGatePolicy{MinCandidateRequests: 20, Max5xxRate: .01}
		candidate := map[string]any{"request_count": 3, "status_2xx_rate": 2.0 / 3, "has_status_class_counts": true}
		if hardFailure {
			candidate["error_5xx_rate"] = 1.0 / 3
		}
		svc := &Service{releaseGateMetricsQuerier: releaseMetricsByIDQuerier{metrics: map[string]map[string]any{"candidate": candidate, "stable": {"request_count": 200, "status_2xx_rate": .85, "has_status_class_counts": true}}}}
		state := &safeRolloutState{Candidate: model.AppRelease{ID: "candidate"}, StableRelease: model.AppRelease{ID: "stable"}}
		assessment := svc.releaseGateEvaluator().EvaluateCanary(context.Background(), state.CandidateApp.ID, state.Candidate, state.StableRelease.ID, policy)
		gate := assessment.Gate
		testkit.Equal(t, gate.Status, model.AppReleaseGateStatusFail, "initial sample must not pass")
		testkit.Equal(t, assessment.MayCollectMoreSamples([]int{25, 50, 100}, 0), !hardFailure, "only an isolated sample deficit may advance")
	}
}

func TestMatchedSampleDeficitNeverBypassesFailuresOrFinalPromotion(t *testing.T) {
	policy := model.AppReleaseGatePolicy{MinCandidateRequests: 20, Max5xxRate: 0.2}
	for _, scenario := range []string{"deficit", "absolute_error", "relative_error", "stable_missing", "query_failure", "enough_samples"} {
		t.Run(scenario, func(t *testing.T) {
			candidate := map[string]any{"request_count": 35.}
			stable := map[string]any{"request_count": 50.}
			q := &matchedLatencyGateQuerier{rawPreferredReleaseMetricsQuerier: rawPreferredReleaseMetricsQuerier{raw: map[string]map[string]any{"new": candidate, "old": stable}}}
			switch scenario {
			case "absolute_error":
				candidate["error_5xx_rate"] = 0.3
			case "relative_error":
				candidate["error_5xx_rate"] = 0.1
			case "stable_missing":
				stable["request_count"] = 0.
			case "query_failure":
				q.err = errors.New("matched latency cohort request count 0 is below minimum 20")
			case "enough_samples":
				q.cohorts = []releaseflow.ReleaseGateLatencyCohort{{ReleaseID: "new", Requests: 35}, {ReleaseID: "old", Requests: 50}}
			}
			e := releaseflow.ReleaseGateEvaluator{MetricsQuerier: q}
			check := e.EvaluateCanary(context.Background(), "app", model.AppRelease{ID: "new"}, "old", policy)
			if (check.Gate.Status == model.AppReleaseGateStatusPass) != (scenario == "enough_samples") {
				t.Fatalf("unexpected gate status: %+v", check.Gate)
			}
			for i := range check.Gate.Failures {
				check.Gate.Failures[i] = "诊断信息已翻译"
			}
			steps := []int{25, 50, 100}
			if check.MayCollectMoreSamples(steps, 0) != (scenario == "deficit") {
				t.Fatalf("incorrect decision after diagnostic change: %+v", check.Gate)
			}
			if check.MayCollectMoreSamples(steps, 1) || check.MayCollectMoreSamples(steps, 2) {
				t.Fatal("a sample deficit must never permit a transition to 100%")
			}
		})
	}
}
