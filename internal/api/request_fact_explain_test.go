package api

import (
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRequestExplainBufferFailureAndSuccessfulFallback(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		status   int
		fallback bool
		want     string
	}{{"historical-buffer-rejection", 503, false, "edge.body_buffer_error"}, {"recovered", 200, true, "none"}, {"origin-early-auth", 401, true, "http.error_response"}} {
		t.Run(tc.name, func(t *testing.T) {
			_, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
			at := time.Now().UTC().Add(-time.Minute)
			summary := map[string]any{"edge_request_id": "edge_example", "request_body_complete": tc.status != 503 && tc.status != 401, "request_body_buffer_error": "/private/credential secret", "request_body_buffer_budget_bytes": 0}
			if tc.fallback {
				summary["request_body_buffer_stream_fallback"] = true
				summary["origin_connected"] = true
				summary["request_body_buffer_budget_snapshot"] = map[string]any{"available_bytes": 17, "reserve_bytes": 20, "budget_bytes": 0, "reason": "disk_reserve_threshold", "sampled_at": at.Format(time.RFC3339Nano)}
			}
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := json.Marshal(summary)
				json.NewEncoder(w).Encode(map[string]any{"ts": at.Format(time.RFC3339Nano), "status_code": tc.status, "evidence_source": "request_facts", "summary_json": string(b)})
			}))
			defer backend.Close()
			server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: backend.URL}.Normalize()
			response := performJSONRequest(t, server, http.MethodGet, "/v1/admin/requests/edge_example/explain?since=1h", adminKey, nil)
			var result model.RequestExplainResponseEnvelope
			mustDecodeJSON(t, response, &result)
			testkit.Requiref(t, !(result.Explain.ErrorClass != tc.want || result.Explain.Evidence["request_body_buffer_budget_bytes"] != "0"), "explain=%+v", result.Explain)
			testkit.Requiref(t, !(!tc.fallback && (len(result.Explain.Attribution) != 1 || result.Explain.Attribution[0] != "edge_request_body_buffer")), "attribution=%v", result.Explain.Attribution)
			testkit.Require(t, !(tc.fallback && result.Explain.Evidence["buffer_decision_available_bytes"] != "17"), "snapshot lost")
			testkit.Require(t, !(strings.Contains(response.Body.String(), "private") || strings.Contains(response.Body.String(), "credential")), "raw error leaked")
		})
	}
}

func TestRequestExplainQueriesRealIDsAcrossRequestFactsAndPlatformEvents(t *testing.T) {
	t.Parallel()
	for _, source := range []string{"request_facts", "app_events"} {
		t.Run(source, func(t *testing.T) {
			storeState, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
			at := time.Now().UTC().Add(-time.Minute)
			id := "edge_abcd_1234"
			// An aggregate with even the same ID must not supply the request's status.
			mustNoErr(t, storeState.RecordEdgePerformanceSamples([]model.EdgePerformanceSample{{ID: id, Hostname: "wrong.example.test", StatusCode: 200, SampledAt: at, SampleCount: 1}}, time.Time{}))
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query().Get("query")
				for _, want := range []string{"FROM request_facts", "FROM app_events", "event_type = 'request_fact_incomplete'", "JSONExtractString(summary_json, 'edge_request_id')", "trace_id = '" + id + "'", "LIMIT 2", "max_threads = 1", "max_memory_usage = 134217728"} {
					testkit.Checkf(t, strings.Contains(query, want), "missing %q in %s", want, query)
				}
				summary := `{"edge_request_id":"edge_abcd_1234","request_content_length":40000,"request_body_read_bytes":30000,"request_body_complete":false,"origin_dns_ms":3,"origin_ttfb_ms":300001,"authorization":"Bearer private","request_body_read_error":""}`
				_ = json.NewEncoder(w).Encode(map[string]any{"ts": at.Format(time.RFC3339Nano), "evidence_source": source, "trace_id": "trace_example", "request_id": "", "status_code": 408, "hostname": "api.example.test", "method": "POST", "path_template": "/v1?token=private", "summary_json": summary})
			}))
			defer backend.Close()
			server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: backend.URL}.Normalize()
			recorder := performJSONRequest(t, server, http.MethodGet, "/v1/admin/requests/"+id+"/explain?since=2h", adminKey, nil)
			testkit.Requiref(t, recorder.Code == 200, "%d %s", recorder.Code, recorder.Body.String())
			var result model.RequestExplainResponseEnvelope
			mustDecodeJSON(t, recorder, &result)
			e := result.Explain
			testkit.Requiref(t, !(!e.Found || e.StatusCode != 408 || e.Hostname != "api.example.test" || e.RequestBodyReadBytes == nil || *e.RequestBodyReadBytes != 30000 || e.ErrorClass != "edge.body_incomplete" || e.Evidence["source"] != source || e.PathPrefix != "/v1"), "wrong request attribution: %+v", e)
			testkit.Requiref(t, !(e.OriginFailureClass != "" || e.RuntimeNode != ""), "inferred cause or current topology: %+v", e)
			testkit.Require(t, !strings.Contains(recorder.Body.String(), "private"), "raw request material leaked")
		})
	}
}

func TestRequestExplainDistinguishesUnavailableAbsentAmbiguousAndUnauthorized(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body, status string
		httpStatus         int
	}{{"empty", "", "not_found", 200}, {"failed-backend", "password=private", "backend_unavailable", 500}, {"ambiguous", "{}\n{}\n", "ambiguous", 200}, {"invalid-record", "{}\n", "invalid_record", 200}} {
		t.Run(tc.name, func(t *testing.T) {
			_, server, apiKey, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
			calls := 0
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(tc.httpStatus)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer backend.Close()
			server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: backend.URL}.Normalize()
			path := "/v1/admin/requests/edge_abcd_1234/explain?since=1h"
			denied := performJSONRequest(t, server, http.MethodGet, path, apiKey, nil)
			testkit.Requiref(t, !(denied.Code != 403 || calls != 0), "unauthorized lookup: %d calls=%d", denied.Code, calls)
			response := performJSONRequest(t, server, http.MethodGet, path, adminKey, nil)
			var result model.RequestExplainResponseEnvelope
			mustDecodeJSON(t, response, &result)
			testkit.Requiref(t, !(result.Explain.Found || result.Explain.Evidence["lookup_status"] != tc.status), "unexpected lookup: %+v", result.Explain)
			testkit.Require(t, !strings.Contains(response.Body.String(), "password"), "query error leaked")
			server.observabilityConfig.Enabled = false
			response = performJSONRequest(t, server, http.MethodGet, path, adminKey, nil)
			mustDecodeJSON(t, response, &result)
			testkit.Requiref(t, !(result.Explain.Evidence["lookup_status"] != "not_configured" || calls != 1), "disabled query: %+v calls=%d", result.Explain, calls)
		})
	}
}

func TestRecordedRequestQueryEscapesIdentifiersAndBoundsWindow(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	query := recordedRequestQuery("req_' OR 1=1 --", at, at.Add(time.Hour))
	testkit.ContainsAll(t, query, `req_\' OR 1=1 --`, "ts >= parseDateTime64BestEffort('2026-01-01T00:00:00Z')", "ts <= parseDateTime64BestEffort('2026-01-01T01:00:00Z')")
}

func TestRequestExplainTraceAndApplicationIDsDoNotInventMissingMeasurements(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		id     string
		status int
		class  string
	}{{"trace_example", 200, "none"}, {"req_example", 408, "http.request_timeout"}} {
		t.Run(tc.id, func(t *testing.T) {
			_, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
			at := time.Now().UTC().Add(-time.Minute)
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"ts": at.Format(time.RFC3339Nano), "evidence_source": "request_facts", "trace_id": "trace_example", "request_id": "req_example", "status_code": tc.status, "summary_json": `{"edge_request_id":"edge_abcd_1234","origin_dns_ms":8,"origin_connect_ms":12,"request_content_length":40000}`})
			}))
			defer backend.Close()
			server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: backend.URL}.Normalize()
			response := performJSONRequest(t, server, http.MethodGet, "/v1/admin/requests/"+tc.id+"/explain?since=1h", adminKey, nil)
			var result model.RequestExplainResponseEnvelope
			mustDecodeJSON(t, response, &result)
			e := result.Explain
			testkit.Requiref(t, !(!e.Found || e.ErrorClass != tc.class || e.OriginFailureClass != "" || e.BodyIncompleteCount != 0 || e.BodyReadErrorCount != 0), "invented missing measurements or failure: %+v", e)
			if _, exists := e.Evidence["request_body_read_complete"]; exists {
				t.Fatal("missing read-byte measurement was treated as zero")
			}
		})
	}
}

func TestRequestExplainComparesDirectStagesWithoutSummingOrAssumingCausation(t *testing.T) {
	_, server, _, adminKey, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	at := time.Now().UTC().Add(-time.Minute)
	const id = "edge_stage_fixture"
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		summary := `{"request_body_read_bytes":2640000,"request_body_complete":true,"dispatch_wait_ms":0,"file_write_ms":18,"body_read_block_ms":103170,"first_body_byte_ms":812,"last_body_byte_ms":103250,"before_origin_ms":103299,"origin_acquire_ms":10,"origin_response_wait_ms":5170,"origin_total_ms":110000,"origin_connect_ms":-1,"origin_dns_ms":"invalid","response_write_ms":0.4,"max_response_write_ms":8,"client_ip":"private"}`
		_ = json.NewEncoder(w).Encode(map[string]any{"ts": at.Format(time.RFC3339Nano), "evidence_source": "request_facts", "request_id": id, "status_code": 200, "summary_json": summary})
	}))
	defer backend.Close()
	server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: backend.URL}.Normalize()
	response := performJSONRequest(t, server, http.MethodGet, "/v1/admin/requests/"+id+"/explain?since=1h", adminKey, nil)
	if response.Code != http.StatusOK {
		t.Fatal(response.Body.String())
	}
	var result model.RequestExplainResponseEnvelope
	mustDecodeJSON(t, response, &result)
	e := result.Explain
	a := e.TimingAnalysis
	if a == nil || !slices.Equal(a.LongestObserved, []string{"body_read_block"}) || !slices.Equal(a.NextEvidence, []string{"client_and_proxy_transfer"}) {
		t.Fatalf("incorrect largest recorded stage: %+v", a)
	}
	if !slices.Equal(a.ShorterObserved, []string{"dispatch_wait", "file_write", "origin_response_wait"}) || !slices.Contains(a.Missing, "origin_connect") {
		t.Fatalf("wrong counterevidence: %+v", a)
	}
	if e.DispatchWaitMS == nil || *e.DispatchWaitMS != 0 || e.OriginConnectMS != nil || e.OriginDNSMS != nil || e.ResponseWriteMS != nil || e.OriginFailureClass != "" {
		t.Fatalf("wrong presence or invented cause: %+v", e)
	}
	if e.ErrorClass != "none" || strings.Contains(response.Body.String(), "private") {
		t.Fatal("successful request was attributed an error or disclosed raw evidence")
	}
}

func TestRequestTimingTiesAndUnknowns(t *testing.T) {
	var r model.RequestExplainResponse
	a := explainRequestTimings(map[string]any{"origin_dns_ms": float64(5), "origin_connect_ms": float64(5)}, &r)
	if !slices.Equal(a.LongestObserved, []string{"origin_dns", "origin_connect"}) || !slices.Equal(a.NextEvidence, []string{"origin_trace"}) {
		t.Fatalf("tie or follow-up lost: %+v", a)
	}
	a = explainRequestTimings(map[string]any{"dispatch_wait_ms": float64(0), "origin_total_ms": float64(9000)}, &r)
	if len(a.LongestObserved) != 0 || len(a.Missing) != 7 || len(a.ShorterObserved) > 0 {
		t.Fatalf("invented dominant stage: %+v", a)
	}
}

func TestRequestExplainPreservesObservedCodesAndIndependentBodyEvidence(t *testing.T) {
	at := time.Date(2026, time.January, 1, 0, 1, 0, 0, time.UTC)
	const fallback = `{"request_body_buffer_stream_fallback":true,"origin_connected":true}`
	for _, tc := range []struct {
		name                 string
		status               int
		summary              string
		wantCode             int
		wantClass, wantPlane string
	}{
		{"missing", 0, "{}", 0, "incomplete_request_fact", "unknown"},
		{"below range", 99, "{}", 0, "incomplete_request_fact", "unknown"},
		{"above range", 1000, "{}", 0, "incomplete_request_fact", "unknown"},
		{"lower bound", 100, "{}", 100, "none", "none"},
		{"request timeout", 408, "{}", 408, "http.request_timeout", "unknown"},
		{"server error", 599, fallback, 599, "http.error_response", "unknown"},
		{"outside HTTP", 600, "{}", 600, "http.nonstandard_status", "unknown"},
		{"fallback reached origin", 712, fallback, 712, "http.nonstandard_status", "unknown"},
		{"unrelated buffer observation", 999, `{"request_body_buffer_error":"unavailable"}`, 999, "http.nonstandard_status", "unknown"},
		{"incomplete body", 712, `{"request_body_complete":false}`, 712, "edge.body_incomplete", "data_plane"},
		{"read failed", 712, `{"request_body_buffer_stream_fallback":true,"origin_connected":true,"request_body_read_error":"canceled"}`, 712, "edge.body_read_error", "data_plane"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{
					"request_id": "event", "ts": at.Format(time.RFC3339Nano), "evidence_source": "request_facts",
					"status_code": tc.status, "summary_json": tc.summary,
				})
			}))
			defer backend.Close()
			s := &Server{observabilityConfig: observability.Config{Enabled: true, ClickHouseDSN: backend.URL}.Normalize()}
			got := s.explainRecordedRequest(t.Context(), "event", at.Add(-time.Minute), at.Add(time.Minute))
			if !got.Found || got.StatusCode != tc.wantCode || got.ErrorClass != tc.wantClass || got.FailurePlane != tc.wantPlane {
				t.Fatalf("found=%t code=%d class=%q plane=%q, want %d %q %q", got.Found, got.StatusCode, got.ErrorClass, got.FailurePlane, tc.wantCode, tc.wantClass, tc.wantPlane)
			}
		})
	}
}
