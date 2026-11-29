package releaseflow

import (
	"context"
	"math"
	"strconv"
	"strings"
	"time"
)

// RawGateMetrics evaluates an explicit release from request facts through a
// caller-provided query transport. Its result is the interactive gate contract.
type RawGateMetrics struct {
	Query func(context.Context, string) ([]map[string]any, error)
}

func (q RawGateMetrics) QueryReleaseGateMetrics(ctx context.Context, appID, releaseID, releaseRole string, window time.Duration) (map[string]any, error) {
	until := time.Now().UTC()
	since := until.Add(-window)
	query := "SELECT " +
		"count() AS request_count, " +
		"countIf(status_code >= 500) AS error_5xx_count, " +
		"countIf(error_type = 'upstream_error') AS edge_upstream_error_count, " +
		"quantileTDigest(0.95)(toFloat64(ttfb_ms)) AS p95_ttfb_ms, " +
		"quantileTDigestIf(0.99)(toFloat64(duration_ms), NOT " + clickHouseStreamingPredicate() + ") AS p99_duration_ms " +
		"FROM request_facts WHERE app_id = " + quoteClickHouseString(appID) +
		" AND ts >= parseDateTime64BestEffort(" + quoteClickHouseString(since.Format(time.RFC3339)) + ")" +
		" AND ts <= parseDateTime64BestEffort(" + quoteClickHouseString(until.Format(time.RFC3339)) + ")" +
		" AND " + rawReleaseCondition(releaseID, releaseRole) + " FORMAT JSONEachRow"
	rows, err := q.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return map[string]any{}, nil
	}
	row := rows[0]
	requestCount := finiteGateMetric(row, "request_count")
	error5xxCount := finiteGateMetric(row, "error_5xx_count")
	upstreamErrorCount := finiteGateMetric(row, "edge_upstream_error_count")
	error5xxRate := 0.0
	upstreamErrorRate := 0.0
	if requestCount > 0 {
		error5xxRate = error5xxCount / requestCount
		upstreamErrorRate = upstreamErrorCount / requestCount
	}
	return map[string]any{
		"request_count":             requestCount,
		"error_5xx_count":           error5xxCount,
		"edge_upstream_error_count": upstreamErrorCount,
		"error_5xx_rate":            error5xxRate,
		"edge_upstream_error_rate":  upstreamErrorRate,
		"p95_ttfb_ms":               finiteGateMetric(row, "p95_ttfb_ms"),
		"p99_duration_ms":           finiteGateMetric(row, "p99_duration_ms"),
	}, nil
}

func rawReleaseCondition(releaseID, releaseRole string) string {
	if id := strings.TrimSpace(releaseID); id != "" {
		return "JSONExtractString(summary_json, 'release_id') = " + quoteClickHouseString(id)
	}
	return "JSONExtractString(summary_json, 'release_role') = " + quoteClickHouseString(strings.TrimSpace(releaseRole))
}

func finiteGateMetric(metrics map[string]any, key string) float64 {
	value := FloatMetric(metrics, key)
	if text, ok := metrics[key].(string); ok {
		value, _ = strconv.ParseFloat(strings.TrimSpace(text), 64)
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0
	}
	return value
}
