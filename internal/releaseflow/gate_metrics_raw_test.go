package releaseflow

import (
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"math"
	"strings"
	"testing"
	"time"
)

func TestRawGateMetricsKeepScopedQueriesAndFiniteValues(t *testing.T) {
	metrics := RawGateMetrics{Query: func(_ context.Context, query string) ([]map[string]any, error) {
		for _, want := range []string{`app_id = 'app\\name'`, `JSONExtractString(summary_json, 'release_id') = 'release\'name'`, "NOT " + clickHouseStreamingPredicate()} {
			testkit.Checkf(t, strings.Contains(query, want), "query omitted %q", want)
		}
		return []map[string]any{{"request_count": "12", "error_5xx_count": json.Number("3"), "edge_upstream_error_count": int64(6), "p95_ttfb_ms": math.NaN(), "p99_duration_ms": "+Inf"}}, nil
	}}
	row, err := metrics.QueryReleaseGateMetrics(t.Context(), `app\name`, " release'name ", "candidate", time.Minute)
	testkit.NoErr(t, err)
	for key, want := range map[string]float64{"request_count": 12, "error_5xx_rate": 0.25, "edge_upstream_error_rate": 0.5, "p95_ttfb_ms": 0, "p99_duration_ms": 0} {
		if got := row[key]; got != want {
			t.Errorf("%s = %v, want %v", key, got, want)
		}
	}
}
