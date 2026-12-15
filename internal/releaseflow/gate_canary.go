package releaseflow

import (
	"context"
	"fmt"
	"maps"

	"fugue/internal/model"
)

// CanaryAssessment carries an ephemeral decision alongside the serializable
// evidence. Historical messages cannot authorize the next traffic weight.
type CanaryAssessment struct {
	Gate        model.AppReleaseGateResult
	samplesOnly bool
}

// MayCollectMoreSamples permits only a later, already configured partial
// weight. The final promotion always requires a separate passing check.
func (a CanaryAssessment) MayCollectMoreSamples(steps []int, index int) bool {
	if !a.samplesOnly || index < 0 || index >= len(steps)-1 {
		return false
	}
	current, next := steps[index], steps[index+1]
	return current > 0 && next > current && next < 100
}

func (e ReleaseGateEvaluator) EvaluateCanary(ctx context.Context, appID string, candidate model.AppRelease, stableID string, policy model.AppReleaseGatePolicy) CanaryAssessment {
	window := gateWindow(policy)
	gate := e.activeGate(ctx, candidate, policy.Probes, window)
	if e.MetricsQuerier == nil {
		return unavailableCanary(gate, "comparative release metrics unavailable: metrics querier is not configured")
	}
	query := e.MetricsQuerier.QueryReleaseGateMetrics
	if raw, ok := e.MetricsQuerier.(ReleaseGateRawMetricsQuerier); ok {
		query = raw.QueryReleaseGateRawMetrics
	}
	candidateMetrics, err := query(ctx, appID, candidate.ID, candidate.Role, window)
	if err != nil {
		return unavailableCanary(gate, "comparative candidate release metrics unavailable: "+err.Error())
	}
	gate.Metrics = maps.Clone(candidateMetrics)
	if gate.Metrics == nil {
		gate.Metrics = map[string]any{}
	}
	gate.Evidence = append(gate.Evidence, ReleaseGateMetricEvidence(candidateMetrics)...)
	findings := metricFindings(candidateMetrics, policy)
	stableMetrics, err := query(ctx, appID, stableID, model.AppReleaseRoleStable, window)
	if err != nil {
		gate.Failures = append(gate.Failures, findings.messages()...)
		return unavailableCanary(gate, "comparative stable release metrics unavailable: "+err.Error())
	}
	comparison := BuildReleaseGateComparisonMetrics(candidateMetrics, stableMetrics)
	if q, ok := e.MetricsQuerier.(ReleaseGateLatencyCohortsQuerier); ok {
		latency, err := compareLatencyWindows(ctx, q, appID, candidate.ID, stableID, policy, window)
		if err != nil {
			gate.Failures = append(gate.Failures, findings.messages()...)
			gate.Failures = append(gate.Failures, "comparative latency cohorts unavailable: "+err.Error())
			gate.Status = model.AppReleaseGateStatusFail
			return CanaryAssessment{Gate: gate}
		}
		comparison["latency_comparison"] = latency.metrics
		comparison["latency_cohorts_evaluated"] = true
		findings.deficits = append(findings.deficits, latency.findings.deficits...)
		findings.failures = append(findings.failures, latency.findings.failures...)
		gate.Warnings = append(gate.Warnings, latency.warnings...)
		gate.Evidence = append(gate.Evidence, fmt.Sprintf("matched latency cohorts=%d candidate_requests=%.0f", len(latency.metrics["cohorts"].([]map[string]any)), FloatMetric(latency.metrics, "matched_candidate_requests")))
	} else if policy.LatencyCohortModel {
		findings.failures = append(findings.failures, "model latency cohort correlation is unavailable")
	}
	for _, key := range []string{"request_count", "error_5xx_rate", "edge_upstream_error_rate", "status_2xx_rate", "status_4xx_rate", "p95_ttfb_ms", "p99_duration_ms"} {
		gate.Metrics["stable_"+key] = FloatMetric(stableMetrics, key)
	}
	gate.Metrics["comparison"] = comparison
	gate.Evidence = append(gate.Evidence, ReleaseGateComparisonEvidence(comparison)...)
	findings.failures = append(findings.failures, ReleaseGateComparisonFailures(comparison, policy)...)
	samplesOnly := policy.MinCandidateRequests > 0 && len(gate.Failures) == 0 && findings.samplesOnly()
	gate.Failures = append(gate.Failures, findings.messages()...)
	if len(gate.Failures) > 0 {
		gate.Status = model.AppReleaseGateStatusFail
	}
	return CanaryAssessment{Gate: gate, samplesOnly: samplesOnly}
}

func unavailableCanary(gate model.AppReleaseGateResult, message string) CanaryAssessment {
	gate.Warnings = append(gate.Warnings, message)
	gate.Failures = append(gate.Failures, message)
	gate.Status = model.AppReleaseGateStatusFail
	return CanaryAssessment{Gate: gate}
}
