package api

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"fugue/internal/api/internal/queryrow"
	"fugue/internal/model"
)

// Request IDs and aggregate edge_perf IDs describe different objects. Never
// substitute a nearby performance sample or the current route for a request fact.
func (s *Server) explainRecordedRequest(ctx context.Context, id string, since, now time.Time) model.RequestExplainResponse {
	result := model.RequestExplainResponse{
		RequestID: id, ErrorClass: "not_observed", FailurePlane: "control_plane_observability",
		SecretSafe: true, GeneratedAt: now,
		Evidence: map[string]string{"since": since.Format(time.RFC3339Nano), "until": now.Format(time.RFC3339Nano), "lookup_status": "not_found", "source": "request_telemetry"},
	}
	if !s.observabilityConfig.Enabled || strings.TrimSpace(s.observabilityConfig.ClickHouseDSN) == "" {
		result.ErrorClass = "evidence_unavailable"
		result.Evidence["lookup_status"] = "not_configured"
		return result
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	rows, err := s.queryAppObservabilityClickHouse(ctx, recordedRequestQuery(id, since, now))
	if err != nil {
		// Backend errors can contain credentials, SQL and internal addresses.
		result.ErrorClass = "evidence_unavailable"
		result.Evidence["lookup_status"] = "backend_unavailable"
		return result
	}
	if len(rows) == 0 {
		result.Evidence["missing_evidence"] = "request_fact_in_window; collection and retention coverage unknown"
		return result
	}
	if len(rows) > 1 {
		result.ErrorClass = "ambiguous_request"
		result.Evidence["lookup_status"] = "ambiguous"
		return result
	}
	row := rows[0]
	summary := parseJSONMapField(row["summary_json"])
	if id != queryrow.String(row, "request_id") && id != queryrow.String(row, "trace_id") && id != queryrow.String(summary, "edge_request_id") {
		result.ErrorClass = "evidence_unavailable"
		result.Evidence["lookup_status"] = "invalid_record"
		return result
	}
	observed, ok := parseAppObservabilityRequestTimestamp(queryrow.String(row, "ts"))
	if !ok || observed.Before(since) || observed.After(now) {
		result.ErrorClass = "evidence_unavailable"
		result.Evidence["lookup_status"] = "invalid_record"
		return result
	}
	result.Found = true
	result.SampledAt = observed
	result.Evidence["lookup_status"] = "found"
	result.Evidence["source"] = queryrow.String(row, "evidence_source")
	result.Evidence["attribution_kind"] = "observed_stages; root cause not inferred from durations"
	result.EdgeID = requestEvidenceToken(queryrow.String(row, "edge_id"))
	result.EdgeGroupID = requestEvidenceToken(queryrow.String(row, "edge_group_id"))
	result.Hostname = requestEvidenceToken(queryrow.String(row, "hostname"))
	result.Method = requestEvidenceToken(queryrow.String(row, "method"))
	result.PathPrefix = redactedAppObservabilityRequestPath(queryrow.String(row, "path_template"))
	result.RouteGeneration = requestEvidenceToken(queryrow.String(row, "route_generation"))
	for _, key := range []string{"trace_id", "request_id", "runtime_id", "app_id"} {
		if value := requestEvidenceToken(queryrow.String(row, key)); value != "" {
			result.Evidence[key] = value
		}
	}
	if value := requestEvidenceToken(queryrow.String(summary, "edge_request_id")); value != "" {
		result.Evidence["edge_request_id"] = value
	}
	status, _ := appObservabilitySummaryMilliseconds(row, "status_code")
	if validObservedStatus(status) {
		result.StatusCode = int(status)
	}
	result.TimingAnalysis = explainRequestTimings(summary, &result)
	// An omitted measurement is not a measured zero or proof of an incomplete body.
	if complete, ok := summary["request_body_complete"].(bool); ok {
		result.Evidence["request_body_read_complete"] = fmt.Sprint(complete)
		if !complete {
			result.BodyIncompleteCount = 1
		}
	}
	result.ErrorClass, result.FailurePlane = "none", "none"
	streamFallback, _ := summary["request_body_buffer_stream_fallback"].(bool)
	httpError := result.StatusCode >= 400 && result.StatusCode <= 599
	bufferFailure := httpError && result.StatusCode >= 500 && !streamFallback && queryrow.String(summary, "request_body_buffer_error") != ""
	// Copy only bounded typed evidence. Raw error messages can contain local
	// paths or credentials; historical records may lack all budget fields.
	for _, key := range []string{"request_body_buffer_reason"} {
		if value := requestEvidenceToken(queryrow.String(summary, key)); value != "" {
			result.Evidence[key] = value
		}
	}
	for _, key := range []string{"request_body_buffer_budget_bytes", "request_body_buffer_used_bytes", "request_body_buffer_active_requests", "request_body_limit_bytes"} {
		if value, ok := appObservabilitySummaryMilliseconds(summary, key); ok {
			result.Evidence[key] = fmt.Sprint(value)
		}
	}
	if value, ok := summary["request_body_buffer_stream_fallback"].(bool); ok {
		result.Evidence["request_body_buffer_stream_fallback"] = fmt.Sprint(value)
	}
	if snapshot, ok := summary["request_body_buffer_budget_snapshot"].(map[string]any); ok {
		for _, key := range []string{"available_bytes", "reserve_bytes", "requested_bytes", "budget_bytes", "used_bytes", "active_requests"} {
			if value, ok := appObservabilitySummaryMilliseconds(snapshot, key); ok {
				result.Evidence["buffer_decision_"+key] = fmt.Sprint(value)
			}
		}
		for _, key := range []string{"sampled_at", "mode", "path_errno", "parent_errno", "reason"} {
			if value := requestEvidenceToken(queryrow.String(snapshot, key)); value != "" {
				result.Evidence["buffer_decision_"+key] = value
			}
		}
	}
	switch {
	case bufferFailure:
		result.ErrorClass, result.FailurePlane = "edge.body_buffer_error", "data_plane"
	case streamFallback && httpError && summary["origin_connected"] == true:
		// An origin may reject authentication before consuming the upload.
		// Partial client reads then describe timing, not the source of the 4xx.
		result.ErrorClass, result.FailurePlane = "http.error_response", "unknown"
	case queryrow.String(summary, "request_body_read_error") != "":
		result.BodyReadErrorCount = 1
		result.ErrorClass, result.FailurePlane = "edge.body_read_error", "data_plane"
	case result.BodyIncompleteCount > 0:
		result.ErrorClass, result.FailurePlane = "edge.body_incomplete", "data_plane"
	case result.StatusCode == http.StatusRequestTimeout:
		result.ErrorClass, result.FailurePlane = "http.request_timeout", "unknown"
	case result.StatusCode >= 600:
		result.ErrorClass, result.FailurePlane = "http.nonstandard_status", "unknown"
	case httpError:
		result.ErrorClass, result.FailurePlane = "http.error_response", "unknown"
	case result.StatusCode == 0:
		result.ErrorClass, result.FailurePlane = "incomplete_request_fact", "unknown"
	}
	result.Attribution = requestAttributionFromSample(model.EdgePerformanceSample{
		BodyReadErrorCount: result.BodyReadErrorCount, BodyIncompleteCount: result.BodyIncompleteCount,
		UploadEffectiveBPS: observedAmount(result.UploadEffectiveBPS), MaxReadGapMS: observedAmount(result.MaxReadGapMS),
		OriginDNSMS: observedAmount(result.OriginDNSMS), OriginConnectMS: observedAmount(result.OriginConnectMS),
		OriginTTFBMS: observedAmount(result.OriginTTFBMS), OriginResponseWaitMS: observedAmount(result.OriginResponseWaitMS),
	})
	result.FailureContracts = requestFailureContractsFromAttribution(result.Attribution)
	if bufferFailure {
		result.Attribution = []string{"edge_request_body_buffer"}
		result.FailureContracts = []string{"edge_worker"}
	}
	return result
}

// An absent wait contributes no positive attribution signal. The response
// retains its absence separately from a measured zero.
func observedAmount(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

// Timings can overlap. Totals, nested maxima and timestamps from the start of
// the request provide context only and must never compete with direct waits.
func explainRequestTimings(summary map[string]any, r *model.RequestExplainResponse) *model.RequestTimingAnalysis {
	measurement := func(key string) *int64 {
		value, ok := appObservabilitySummaryMilliseconds(summary, key)
		if !ok {
			return nil
		}
		return &value
	}
	r.RequestBodyBytes = measurement("request_content_length")
	r.RequestBodyReadBytes = measurement("request_body_read_bytes")
	r.UploadEffectiveBPS = measurement("avg_bps")
	r.MinWindowBPS = measurement("min_window_bps")
	r.MaxReadGapMS = measurement("max_read_gap_ms")
	r.FirstBodyByteMS = measurement("first_body_byte_ms")
	r.LastBodyByteMS = measurement("last_body_byte_ms")
	r.BeforeOriginMS = measurement("before_origin_ms")
	r.OriginAcquireMS = measurement("origin_acquire_ms")
	r.OriginTTFBMS = measurement("origin_ttfb_ms")
	r.OriginTotalMS = measurement("origin_total_ms")
	r.MaxResponseWriteMS = measurement("max_response_write_ms")
	r.DispatchWaitMS = measurement("dispatch_wait_ms")
	r.BodyReadBlockMS = measurement("body_read_block_ms")
	r.FileWriteMS = measurement("file_write_ms")
	r.OriginDNSMS = measurement("origin_dns_ms")
	r.OriginConnectMS = measurement("origin_connect_ms")
	r.OriginRequestWriteMS = measurement("origin_request_write_ms")
	r.OriginResponseWaitMS = measurement("origin_response_wait_ms")
	r.ResponseWriteMS = measurement("response_write_ms")
	stages := []struct {
		name     string
		ms       *int64
		followup string
	}{
		{"dispatch_wait", r.DispatchWaitMS, "edge_admission"},
		{"body_read_block", r.BodyReadBlockMS, "client_and_proxy_transfer"},
		{"file_write", r.FileWriteMS, "edge_storage"},
		{"origin_dns", r.OriginDNSMS, "origin_trace"},
		{"origin_connect", r.OriginConnectMS, "origin_trace"},
		{"origin_request_write", r.OriginRequestWriteMS, "origin_trace"},
		{"origin_response_wait", r.OriginResponseWaitMS, "origin_trace"},
		{"response_write", r.ResponseWriteMS, "response_delivery"},
	}
	a := &model.RequestTimingAnalysis{LongestObserved: []string{}, ShorterObserved: []string{}, Missing: []string{}, NextEvidence: []string{}}
	var longest int64
	for _, stage := range stages {
		longest = max(longest, observedAmount(stage.ms))
	}
	for _, stage := range stages {
		switch {
		case stage.ms == nil:
			a.Missing = append(a.Missing, stage.name)
		case *stage.ms < longest:
			a.ShorterObserved = append(a.ShorterObserved, stage.name)
		case longest > 0:
			a.LongestObserved = append(a.LongestObserved, stage.name)
			if !slices.Contains(a.NextEvidence, stage.followup) {
				a.NextEvidence = append(a.NextEvidence, stage.followup)
			}
		}
	}
	if longest == 0 {
		a.NextEvidence = append(a.NextEvidence, "request_stage_observations")
	}
	return a
}

func requestEvidenceToken(value string) string {
	if len(value) > 256 || strings.IndexFunc(value, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("_.:-", r))
	}) >= 0 {
		return ""
	}
	return value
}

func recordedRequestQuery(id string, since, until time.Time) string {
	fields := []string{"request_id", "trace_id", "edge_id", "edge_group_id", "hostname", "path_template", "method", "route_generation", "runtime_id", "app_id"}
	eventFields := make([]string, 0, len(fields))
	for _, field := range fields {
		eventFields = append(eventFields, "JSONExtractString(attributes_json, '"+field+"') AS "+field)
	}
	window := "ts >= " + clickHouseDateTime64Literal(since) + " AND ts <= " + clickHouseDateTime64Literal(until)
	match := "(request_id = " + quoteClickHouseString(id) + " OR trace_id = " + quoteClickHouseString(id) + " OR JSONExtractString(summary_json, 'edge_request_id') = " + quoteClickHouseString(id) + ")"
	// Keep N-1 platform facts that were stored as request_fact_incomplete before
	// the collector supported explicit platform route ownership.
	// Query both sources so trace IDs shared by multiple requests stay ambiguous.
	return "SELECT DISTINCT * FROM (" +
		"SELECT ts, " + strings.Join(fields, ", ") + ", status_code, summary_json, 'request_facts' AS evidence_source FROM request_facts WHERE " + window + " AND " + match +
		" UNION ALL SELECT ts, " + strings.Join(eventFields, ", ") + ", toUInt16OrZero(JSONExtractString(attributes_json, 'status_code')) AS status_code, JSONExtractString(attributes_json, 'summary_json') AS summary_json, 'app_events' AS evidence_source FROM app_events WHERE " + window + " AND event_type = 'request_fact_incomplete' AND " + match +
		") ORDER BY ts DESC LIMIT 2 SETTINGS max_threads = 1, max_memory_usage = 134217728 FORMAT JSONEachRow"
}
