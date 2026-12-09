package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func mustReadQueuedEvent(t *testing.T, pipeline *Pipeline) Event {
	t.Helper()
	queued := <-pipeline.queue
	var event Event
	mustNoErr(t, json.Unmarshal(queued.payload, &event))
	return event
}

func TestPipelineInjectsIdentityAndDropsMetricSecrets(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        2,
		MemoryLimitBytes: 4096,
		Identity: Identity{
			TenantID:  "tenant_123",
			ProjectID: "project_123",
			AppID:     "app_123",
			RuntimeID: "runtime_123",
			Component: "runtime",
		},
	}, nil)

	testkit.Require(t, pipeline.Ingest(context.Background(), Event{
		Kind:    EventKindMetric,
		Source:  "unit",
		Message: "authorization=secret",
		Attributes: map[string]string{
			"trace_id":      "trace-123",
			"status_class":  "2xx",
			"access_token":  "secret",
			"custom_metric": "value",
		},
	}), "expected event to be queued")
	event := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, event.Message == "authorization=[REDACTED]", "message was not redacted: %q", event.Message)
	for _, key := range []string{"trace_id", "access_token"} {
		if _, ok := event.Attributes[key]; ok {
			t.Fatalf("expected metric attribute %q to be dropped: %+v", key, event.Attributes)
		}
	}
	for key, want := range map[string]string{
		"tenant_id":    "tenant_123",
		"project_id":   "project_123",
		"app_id":       "app_123",
		"runtime_id":   "runtime_123",
		"component":    "runtime",
		"status_class": "2xx",
	} {
		if got := event.Attributes[key]; got != want {
			t.Fatalf("expected %s=%q, got %q in %+v", key, want, got, event.Attributes)
		}
	}
	testkit.Require(t, pipeline.Snapshot().Redacted != 0, "expected redaction counter to increase")
}

func TestPipelineIdentityDoesNotOverrideEventResourceAttributes(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        2,
		MemoryLimitBytes: 4096,
		Identity: Identity{
			TenantID:  "tenant_agent",
			ProjectID: "project_agent",
			AppID:     "app_agent",
			RuntimeID: "runtime_agent",
			Component: "telemetry-agent",
		},
	}, nil)

	testkit.Require(t, pipeline.Ingest(context.Background(), Event{
		Kind:   EventKindLog,
		Source: "kubernetes://fg-tenant/app-pod/app",
		Attributes: map[string]string{
			"tenant_id":  "tenant_app",
			"project_id": "project_app",
			"app_id":     "app_app",
			"runtime_id": "runtime_app",
			"component":  "app-container",
		},
	}), "expected event to be queued")

	event := mustReadQueuedEvent(t, pipeline)
	for key, want := range map[string]string{
		"tenant_id":  "tenant_app",
		"project_id": "project_app",
		"app_id":     "app_app",
		"runtime_id": "runtime_app",
		"component":  "app-container",
	} {
		if got := event.Attributes[key]; got != want {
			t.Fatalf("expected %s=%q, got %q in %+v", key, want, got, event.Attributes)
		}
	}
}

func TestPipelineQueueAndMemoryLimitDropsWithoutBlocking(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        1,
		MemoryLimitBytes: 512,
	}, nil)
	ok := pipeline.Ingest(context.Background(), Event{Kind: EventKindLog, Source: "unit", Message: strings.Repeat("a", 20)})
	testkit.Require(t, ok, "expected first event to be queued")
	ok = pipeline.Ingest(context.Background(), Event{Kind: EventKindLog, Source: "unit", Message: strings.Repeat("b", 1000)})
	testkit.Require(t, !ok, "expected oversized event to be dropped")
	snap := pipeline.Snapshot()
	testkit.Requiref(t, !(snap.Dropped == 0 || snap.QueueDepth != 1), "unexpected snapshot: %+v", snap)
}

func TestPipelineQueueBudgetUsesOwnedBytesAndReservesCriticalEvidence(t *testing.T) {
	pipeline := NewPipeline(Config{Enabled: true, QueueSize: 100, MemoryLimitBytes: 4096}, nil)
	ordinary := Event{Kind: EventKindLog, Source: "unit", Message: strings.Repeat("ordinary", 64)}
	accepted := 0
	for pipeline.Ingest(context.Background(), ordinary) {
		accepted++
	}
	testkit.Require(t, accepted != 0, "ordinary queue budget rejected every event")
	ordinaryLimit := int64(4096 - 4096/telemetryCriticalQueueReserveDivisor)
	if got := pipeline.Snapshot().QueuedBytes; got > ordinaryLimit {
		t.Fatalf("ordinary events consumed the critical reserve: queued=%d limit=%d", got, ordinaryLimit)
	}
	critical := Event{Kind: EventKindLog, Source: "unit", Attributes: map[string]string{
		"event_type": "edge_route_decision", "decision_id": "decision_123", "bundle_version": "bundle_123", "route_generation": "42",
	}}
	testkit.Require(t, pipeline.Ingest(context.Background(), critical), "critical evidence could not consume its reserved bounded capacity")
	snapshot := pipeline.Snapshot()
	testkit.Requiref(t, snapshot.QueuedBytes <= 4096, "exact serialized queue bytes exceeded the global budget: %+v", snapshot)
	var retained int64
	queuedCount := len(pipeline.queue)
	for range queuedCount {
		queued := <-pipeline.queue
		retained += int64(len(queued.payload))
		pipeline.queue <- queued
	}
	testkit.Requiref(t, retained == snapshot.QueuedBytes, "queue accounting is not byte-exact: retained=%d snapshot=%d", retained, snapshot.QueuedBytes)

	slotPipeline := NewPipeline(Config{Enabled: true, QueueSize: 10, MemoryLimitBytes: 1 << 20}, nil)
	for index := 0; index < 9; index++ {
		testkit.Requiref(t, slotPipeline.Ingest(context.Background(), Event{Kind: EventKindLog, Source: "ordinary"}), "ordinary slot %d was rejected before the reserved capacity", index)
	}
	testkit.Require(t, !slotPipeline.Ingest(context.Background(), Event{Kind: EventKindLog, Source: "ordinary"}), "ordinary event consumed the reserved queue slot")
	testkit.Require(t, slotPipeline.Ingest(context.Background(), critical), "critical evidence could not consume the reserved queue slot")
}

func TestPipelineEnforcesTenantTelemetryQuota(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:                   true,
		QueueSize:                 4,
		MemoryLimitBytes:          4096,
		TenantEventQuotaPerMinute: 1,
	}, nil)
	event := Event{
		Kind:   EventKindLog,
		Source: "unit",
		Attributes: map[string]string{
			"tenant_id": "tenant_123",
			"app_id":    "app_123",
		},
	}
	testkit.Require(t, pipeline.Ingest(context.Background(), event), "expected first tenant event to be queued")
	testkit.Require(t, !pipeline.Ingest(context.Background(), event), "expected second tenant event to be quota dropped")
	snap := pipeline.Snapshot()
	testkit.Requiref(t, !(snap.QueueDepth != 1 || snap.QuotaDropped != 1 || snap.Dropped != 1), "unexpected quota snapshot: %+v", snap)
}

func TestPipelineEnforcesAppTelemetryQuota(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:                true,
		QueueSize:              4,
		MemoryLimitBytes:       4096,
		AppEventQuotaPerMinute: 1,
	}, nil)
	event := Event{
		Kind:   EventKindLog,
		Source: "unit",
		Attributes: map[string]string{
			"tenant_id": "tenant_123",
			"app_id":    "app_123",
		},
	}
	testkit.Require(t, pipeline.Ingest(context.Background(), event), "expected first app event to be queued")
	testkit.Require(t, !pipeline.Ingest(context.Background(), event), "expected second app event to be quota dropped")
	metrics := pipeline.PrometheusMetrics()
	for _, want := range []string{
		`fugue_telemetry_pipeline_events_total{outcome="quota_dropped"} 1`,
		`fugue_telemetry_tenant_events_total{outcome="received"} 1`,
		`fugue_telemetry_tenant_events_total{outcome="dropped"} 1`,
		`fugue_telemetry_tenant_events_total{outcome="quota_dropped"} 1`,
	} {
		testkit.Requiref(t, strings.Contains(metrics, want), "expected quota meter %q, got:\n%s", want, metrics)
	}
	testkit.Requiref(t, !strings.Contains(metrics, `tenant_id=`), "Prometheus tenant meter leaked a high-cardinality tenant label:\n%s", metrics)
}

func TestPipelinePriorityDecisionEvidenceBypassesQuota(t *testing.T) {
	t.Parallel()
	pipeline := NewPipeline(Config{
		Enabled:                   true,
		QueueSize:                 4,
		MemoryLimitBytes:          4096,
		SampleRate:                1,
		TenantEventQuotaPerMinute: 1,
	}, nil)
	ordinary := Event{Kind: EventKindLog, Attributes: map[string]string{"event_type": "app_event", "tenant_id": "tenant_123"}}
	testkit.Require(t, pipeline.Ingest(context.Background(), ordinary), "expected first ordinary event to consume quota")
	decision := Event{Kind: EventKindLog, Attributes: map[string]string{
		"event_type": "edge_route_decision", "tenant_id": "tenant_123", "app_id": "app_123",
		"decision_id": "decision_123", "bundle_version": "bundle_123", "route_generation": "route_123",
	}}
	testkit.Require(t, pipeline.Ingest(context.Background(), decision), "priority decision evidence must bypass quota")
	invariant := Event{Kind: EventKindLog, Attributes: map[string]string{
		"event_type": "request_fact", "tenant_id": "tenant_123", "status_code": "503",
		"status_reason": "runtime invariant violation: image_missing",
	}}
	testkit.Require(t, pipeline.Ingest(context.Background(), invariant), "invariant request evidence must bypass quota")
	application5xx := Event{Kind: EventKindLog, Attributes: map[string]string{
		"event_type": "request_fact", "tenant_id": "tenant_123", "status_code": "500",
		"origin_connected": "true",
	}}
	testkit.Require(t, !pipeline.Ingest(context.Background(), application5xx), "untyped origin-connected application 5xx must not bypass quota or become platform evidence")
	snapshot := pipeline.Snapshot()
	testkit.Requiref(t, !(snapshot.EdgeRouteDecisionEvents != 2 || snapshot.EdgeRouteDecisionDrops != 0), "unexpected priority evidence counters: %+v", snapshot)
}

func TestClassifyPlatformRequestFactNMinusOneCompatibility(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		attrs    map[string]string
		want     string
		priority bool
	}{
		{
			name:  "current explicit field wins",
			attrs: map[string]string{"event_type": "request_fact", "status_code": "503", "status_reason": "runtime invariant violation", "platform_error_class": "origin_connected_application_5xx"},
			want:  model.PlatformErrorClassOriginConnectedApp5xx,
		},
		{
			name:     "explicit latency on successful response",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "200", "platform_error_class": "latency_regression"},
			want:     model.PlatformErrorClassLatencyRegression,
			priority: true,
		},
		{
			name:     "explicit route failure on non-5xx response",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "409", "platform_error_class": "route_unavailable"},
			want:     model.PlatformErrorClassRouteUnavailable,
			priority: true,
		},
		{
			name:     "explicit invariant on non-5xx response",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "200", "platform_error_class": "invariant"},
			want:     model.PlatformErrorClassInvariant,
			priority: true,
		},
		{
			name:     "invalid explicit class on successful response",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "200", "platform_error_class": "future_platform_failure"},
			want:     model.PlatformErrorClassEvidenceUnknown,
			priority: true,
		},
		{
			name:     "legacy invariant reason",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "503", "status_reason": "runtime invariant violation: image_missing"},
			want:     model.PlatformErrorClassInvariant,
			priority: true,
		},
		{
			name:     "legacy unknown evidence",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "503"},
			want:     model.PlatformErrorClassEvidenceUnknown,
			priority: true,
		},
		{
			name:     "legacy origin dns fact",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "502", "origin_dns_error": "lookup failed"},
			want:     model.PlatformErrorClassOriginDNS,
			priority: true,
		},
		{
			name:     "legacy origin connect summary",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "502", "summary_json": `{"origin_connect_error":"connection refused"}`},
			want:     model.PlatformErrorClassOriginConnect,
			priority: true,
		},
		{
			name:     "legacy upstream fact",
			attrs:    map[string]string{"event_type": "request_fact", "status_code": "502", "error_type": "upstream_error"},
			want:     model.PlatformErrorClassOriginUnavailable,
			priority: true,
		},
		{
			name:  "legacy connected application response",
			attrs: map[string]string{"event_type": "request_fact", "status_code": "500", "origin_connected": "true"},
			want:  model.PlatformErrorClassOriginConnectedApp5xx,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			event := classifyPlatformRequestFact(Event{Kind: EventKindLog, Attributes: testCase.attrs})
			if got := event.Attributes["platform_error_class"]; got != testCase.want {
				t.Fatalf("class=%q want=%q", got, testCase.want)
			}
			if got := edgeRouteDecisionEvidenceEvent(event); got != testCase.priority {
				t.Fatalf("priority=%t want=%t class=%q", got, testCase.priority, testCase.want)
			}
		})
	}
}

func TestEveryBlockingPlatformClassBypassesSamplingAndQuota(t *testing.T) {
	t.Parallel()
	blocking := []string{
		model.PlatformErrorClassRouteUnavailable,
		model.PlatformErrorClassNoHealthy,
		model.PlatformErrorClassBundleSignature,
		model.PlatformErrorClassInvariant,
		model.PlatformErrorClassOriginDNS,
		model.PlatformErrorClassOriginConnect,
		model.PlatformErrorClassOriginUnavailable,
		model.PlatformErrorClassDecisionMissing,
		model.PlatformErrorClassEvidenceUnknown,
		model.PlatformErrorClassLatencyRegression,
	}
	for _, class := range blocking {
		t.Run(class, func(t *testing.T) {
			pipeline := NewPipeline(Config{Enabled: true, QueueSize: 2, MemoryLimitBytes: 4096, SampleRate: 1, TenantEventQuotaPerMinute: 1}, nil)
			ordinary := Event{Kind: EventKindLog, Attributes: map[string]string{"event_type": "app_event", "tenant_id": "tenant-1"}}
			testkit.Require(t, pipeline.Ingest(context.Background(), ordinary), "ordinary event did not establish the quota boundary")
			evidence := Event{Kind: EventKindLog, Attributes: map[string]string{"event_type": "request_fact", "tenant_id": "tenant-1", "status_code": "503", "platform_error_class": class}}
			testkit.Requiref(t, pipeline.Ingest(context.Background(), evidence), "blocking class %q did not bypass quota", class)
			sampled := NewPipeline(Config{Enabled: true, QueueSize: 1, MemoryLimitBytes: 4096, SampleRate: 0}, nil)
			testkit.Requiref(t, sampled.Ingest(context.Background(), evidence), "blocking class %q did not bypass sampling", class)
		})
	}

	for _, class := range []string{model.PlatformErrorClassOriginConnectedApp5xx} {
		pipeline := NewPipeline(Config{Enabled: true, QueueSize: 2, MemoryLimitBytes: 4096, SampleRate: 1, TenantEventQuotaPerMinute: 1}, nil)
		ordinary := Event{Kind: EventKindLog, Attributes: map[string]string{"event_type": "app_event", "tenant_id": "tenant-1"}}
		testkit.Require(t, pipeline.Ingest(context.Background(), ordinary), "ordinary event did not establish the quota boundary")
		evidence := Event{Kind: EventKindLog, Attributes: map[string]string{"event_type": "request_fact", "tenant_id": "tenant-1", "status_code": "500", "platform_error_class": class}}
		testkit.Requiref(t, !pipeline.Ingest(context.Background(), evidence), "non-platform class %q incorrectly bypassed quota", class)
	}
}

func TestPipelinePriorityDecisionEvidenceConvergesAcrossReplayAndOutOfOrder(t *testing.T) {
	t.Parallel()
	pipeline := NewPipeline(Config{Enabled: true, QueueSize: 4, MemoryLimitBytes: 4096}, nil)
	request := Event{Kind: EventKindLog, Attributes: map[string]string{
		"event_type": "request_fact", "status_code": "503", "status_reason": "runtime invariant violation: image_missing",
		"decision_id": "decision-1", "bundle_version": "bundle-1", "route_generation": "route-1",
	}}
	decision := Event{Kind: EventKindLog, Attributes: map[string]string{
		"event_type": "edge_route_decision", "decision_id": "decision-1", "bundle_version": "bundle-1", "route_generation": "route-1",
	}}
	testkit.Require(t, !(!pipeline.Ingest(context.Background(), request) || !pipeline.Ingest(context.Background(), request) || !pipeline.Ingest(context.Background(), decision)), "out-of-order request, replay, and later decision must all enter the persistence queue")
	first := mustReadQueuedEvent(t, pipeline)
	second := mustReadQueuedEvent(t, pipeline)
	third := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, !(first.Attributes["platform_error_class"] != model.PlatformErrorClassInvariant || second.Attributes["platform_error_class"] != model.PlatformErrorClassInvariant || third.Attributes["event_type"] != "edge_route_decision"), "priority evidence order or N-1 projection drifted: first=%+v second=%+v third=%+v", first.Attributes, second.Attributes, third.Attributes)
	if got := pipeline.Snapshot().EdgeRouteDecisionEvents; got != 3 {
		t.Fatalf("priority replay accounting=%d want=3", got)
	}
}

func TestPipelinePriorityDecisionDropIsObservableWithoutBlocking(t *testing.T) {
	t.Parallel()
	pipeline := NewPipeline(Config{Enabled: true, QueueSize: 1, MemoryLimitBytes: 4096}, nil)
	event := Event{Kind: EventKindLog, Attributes: map[string]string{"event_type": "edge_route_decision"}}
	testkit.Require(t, pipeline.Ingest(context.Background(), event), "expected first decision event to enter queue")
	testkit.Require(t, !pipeline.Ingest(context.Background(), event), "expected bounded queue to reject duplicate while full")
	snapshot := pipeline.Snapshot()
	testkit.Requiref(t, !(snapshot.EdgeRouteDecisionEvents != 2 || snapshot.EdgeRouteDecisionDrops != 1 || snapshot.Dropped != 1), "critical persistence backpressure was not observable: %+v", snapshot)
	metrics := pipeline.PrometheusMetrics()
	for _, want := range []string{
		"fugue_telemetry_edge_route_decision_events_total 2",
		"fugue_telemetry_edge_route_decision_drops_total 1",
	} {
		testkit.Requiref(t, strings.Contains(metrics, want), "missing fail-observable metric %q:\n%s", want, metrics)
	}
}

func TestPipelineDecisionPersistenceFailureIsObservable(t *testing.T) {
	t.Parallel()
	pipeline := NewPipeline(Config{Enabled: true, QueueSize: 2, BatchSize: 1, MemoryLimitBytes: 4096, RetryMaxAttempts: 1}, nil)
	pipeline.ctx = context.Background()
	pipeline.exporter = &recordingExporter{name: "failed-analytics", failures: 1}
	pipeline.exportBatch([]Event{{Kind: EventKindLog, Attributes: map[string]string{"event_type": "edge_route_decision"}}})
	snapshot := pipeline.Snapshot()
	testkit.Requiref(t, !(snapshot.ExportErrors != 1 || snapshot.EdgeRoutePersistenceErrors != 1), "terminal persistence failure was not observable: %+v", snapshot)
	if !strings.Contains(pipeline.PrometheusMetrics(), "fugue_telemetry_edge_route_decision_persistence_errors_total 1") {
		t.Fatalf("missing persistence failure metric:\n%s", pipeline.PrometheusMetrics())
	}
}

func TestOTLPHTTPReceiverAcceptsJSONWithoutStoringPayload(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        4,
		MaxPayloadBytes:  1024,
		MemoryLimitBytes: 4096,
	}, nil)
	payload := bytes.NewBufferString(`{"resourceSpans":[{"secret":"should-not-be-stored"}]}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", payload)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	pipeline.HandleOTLPHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusAccepted, "expected 202, got %d body=%s", rec.Code, rec.Body.String())
	event := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, !strings.Contains(event.Message, "should-not-be-stored"), "raw OTLP payload leaked into event: %+v", event)
	testkit.Requiref(t, !(event.Kind != EventKindSpan || event.Attributes["path"] != "/v1/traces"), "unexpected OTLP event: %+v", event)
}

func TestOTLPHTTPReceiverParsesJSONSpans(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        4,
		MaxPayloadBytes:  4096,
		MemoryLimitBytes: 4096,
	}, nil)
	payload := bytes.NewBufferString(`{
		"resourceSpans": [{
			"resource": {"attributes": [
				{"key": "service.name", "value": {"stringValue": "checkout-api"}},
				{"key": "fugue.tenant_id", "value": {"stringValue": "tenant_123"}},
				{"key": "fugue.project_id", "value": {"stringValue": "project_123"}},
				{"key": "fugue.app_id", "value": {"stringValue": "app_123"}}
			]},
			"scopeSpans": [{
				"spans": [{
					"traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
					"spanId": "00f067aa0ba902b7",
					"parentSpanId": "0000000000000001",
					"name": "db_wait",
					"startTimeUnixNano": "1717632000000000000",
					"endTimeUnixNano": "1717632000017000000",
					"attributes": [
						{"key": "fugue.request_id", "value": {"stringValue": "req_123"}},
						{"key": "http.response.status_code", "value": {"intValue": "503"}},
						{"key": "Authorization", "value": {"stringValue": "Bearer secret"}}
					],
					"status": {"code": "STATUS_CODE_ERROR", "message": "upstream timeout"}
				}]
			}]
		}]
	}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", payload)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	pipeline.HandleOTLPHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusAccepted, "expected 202, got %d body=%s", rec.Code, rec.Body.String())
	event := mustReadQueuedEvent(t, pipeline)
	for key, want := range map[string]string{
		"event_type":     "request_span",
		"service":        "checkout-api",
		"tenant_id":      "tenant_123",
		"project_id":     "project_123",
		"app_id":         "app_123",
		"trace_id":       "4bf92f3577b34da6a3ce929d0e0e4736",
		"span_id":        "00f067aa0ba902b7",
		"parent_span_id": "0000000000000001",
		"stage":          "db_wait",
		"stage_ms":       "17",
		"request_id":     "req_123",
		"status_code":    "503",
		"error_type":     "upstream timeout",
	} {
		if got := event.Attributes[key]; got != want {
			t.Fatalf("expected %s=%q, got %q in %+v", key, want, got, event.Attributes)
		}
	}
	if _, ok := event.Attributes["Authorization"]; ok {
		t.Fatalf("secret-like OTLP attribute was retained: %+v", event.Attributes)
	}
	testkit.Requiref(t, !(event.Kind != EventKindSpan || event.Message != "otlp span accepted"), "unexpected event: %+v", event)
}

func TestOTLPHTTPReceiverParsesStructuredJSONRequestSummary(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        4,
		MaxPayloadBytes:  4096,
		MemoryLimitBytes: 4096,
	}, nil)
	payload := bytes.NewBufferString(`{
		"events": [{
			"timestamp": "2026-06-06T00:00:00Z",
			"event_type": "request_summary",
			"message": "request finished token=secret",
			"attributes": {
				"tenant_id": "tenant_123",
				"project_id": "project_123",
				"app_id": "app_123",
				"trace_id": "trace_123",
				"request_id": "request_123",
				"status_code": 200,
				"duration_ms": 42,
				"Authorization": "Bearer secret"
			},
			"summary": {
				"scenario": "pilot",
				"mode": "streaming"
			}
		}]
	}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", payload)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	pipeline.HandleOTLPHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusAccepted, "expected 202, got %d body=%s", rec.Code, rec.Body.String())
	event := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, event.Kind == EventKindLog, "expected log event, got %+v", event)
	for key, want := range map[string]string{
		"event_type":       "request_summary",
		"tenant_id":        "tenant_123",
		"project_id":       "project_123",
		"app_id":           "app_123",
		"trace_id":         "trace_123",
		"request_id":       "request_123",
		"status_code":      "200",
		"duration_ms":      "42",
		"summary.scenario": "pilot",
		"summary.mode":     "streaming",
		"otlp_path":        "/v1/logs",
	} {
		if got := event.Attributes[key]; got != want {
			t.Fatalf("expected %s=%q, got %q in %+v", key, want, got, event.Attributes)
		}
	}
	if _, ok := event.Attributes["Authorization"]; ok {
		t.Fatalf("secret-like structured attribute was retained: %+v", event.Attributes)
	}
	testkit.Requiref(t, event.Message == "request finished token=[REDACTED]", "message was not redacted: %q", event.Message)
}

func TestOTLPHTTPReceiverExportsRequestAndAdmissionContractsToClickHouse(t *testing.T) {
	type capturedInsert struct {
		method      string
		query       string
		contentType string
		body        []byte
		err         error
	}
	inserts := make(chan capturedInsert, 2)
	clickHouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		inserts <- capturedInsert{
			method:      r.Method,
			query:       r.URL.Query().Get("query"),
			contentType: r.Header.Get("Content-Type"),
			body:        body,
			err:         err,
		}
		if err != nil {
			http.Error(w, "failed to read insert", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(clickHouse.Close)

	pipeline := NewPipeline(Config{
		Enabled:          true,
		ClickHouseDSN:    clickHouse.URL + "?database=fugue_observability",
		ExportTimeout:    time.Second,
		QueueSize:        4,
		BatchSize:        1,
		MaxPayloadBytes:  32 << 10,
		MemoryLimitBytes: 1 << 20,
		RetryMaxAttempts: 1,
	}, nil)
	mustNoErr(t, pipeline.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := pipeline.Stop(ctx); err != nil {
			t.Errorf("stop telemetry pipeline: %v", err)
		}
	})

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", pipeline.HandleOTLPHTTP)
	receiver := httptest.NewServer(mux)
	t.Cleanup(receiver.Close)

	summary := map[string]any{
		"endpoint":    "/v1/tasks",
		"statusCode":  http.StatusServiceUnavailable,
		"routeSource": "zero_zero",
		"ttftMs":      240,
	}
	summaryJSON, err := json.Marshal(summary)
	mustNoErr(t, err)
	admissionSummary := map[string]any{
		"decision":                        "reject",
		"reason":                          "large_body_capacity_exhausted",
		"request_self_lease_id":           "lease_contract",
		"request_self_request_id":         "request_rejected_contract",
		"request_self_trace_id":           "trace_rejected_contract",
		"runtime_global_large_body_limit": 1,
		"blocking_holders": []map[string]any{{
			"claim_id":   "claim_contract",
			"lease_id":   "lease_holder_contract",
			"request_id": "request_holder_contract",
			"trace_id":   "trace_holder_contract",
		}},
	}
	admissionSummaryJSON, err := json.Marshal(admissionSummary)
	mustNoErr(t, err)
	payload, err := json.Marshal(map[string]any{
		"service": "sample-api-web-api",
		"events": []map[string]any{{
			"kind":          "log",
			"event_type":    "request_summary",
			"source":        "sample-api-web-api",
			"message":       "request_summary",
			"timestamp":     "2026-07-16T03:16:02.720Z",
			"id":            "event_zero_zero_contract",
			"tenant_id":     "tenant_contract",
			"project_id":    "project_contract",
			"app_id":        "app_zero_zero_contract",
			"runtime_id":    "runtime_contract",
			"trace_id":      "trace_zero_zero_contract",
			"span_id":       "span_zero_zero_contract",
			"request_id":    "request_zero_zero_contract",
			"path":          "/v1/tasks",
			"path_template": "/v1/tasks",
			"method":        http.MethodPost,
			"route_id":      "/v1/tasks",
			"status_code":   http.StatusServiceUnavailable,
			"status_class":  "5xx",
			"duration_ms":   6627,
			"ttft_ms":       240,
			"streaming":     true,
			"summary":       summary,
			"summary_json":  string(summaryJSON),
		}, {
			"kind":       "log",
			"event_type": "large_body_admission_decision",
			"source":     "sample-api-ember",
			"message":    "large body admission reject",
			"timestamp":  "2026-07-16T03:16:03.000Z",
			"tenant_id":  "tenant_contract",
			"project_id": "project_contract",
			"app_id":     "app_ember_contract",
			"runtime_id": "runtime_ember_contract",
			"trace_id":   "trace_rejected_contract",
			"request_id": "request_rejected_contract",
			"attributes": map[string]any{
				"fugue_table":                     "app_events",
				"severity":                        "warning",
				"decision":                        "reject",
				"reason":                          "large_body_capacity_exhausted",
				"runtime_global_large_body_limit": 1,
			},
			"summary":      admissionSummary,
			"summary_json": string(admissionSummaryJSON),
		}},
	})
	mustNoErr(t, err)
	req, err := http.NewRequest(http.MethodPost, receiver.URL+"/v1/logs", bytes.NewReader(payload))
	mustNoErr(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := receiver.Client().Do(req)
	mustNoErr(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 202, got %d body=%s", resp.StatusCode, body)
	}

	var requestInsert, appInsert capturedInsert
	for received := 0; received < 2; received++ {
		select {
		case insert := <-inserts:
			switch insert.query {
			case "INSERT INTO fugue_observability.request_facts FORMAT JSONEachRow":
				requestInsert = insert
			case "INSERT INTO fugue_observability.app_events FORMAT JSONEachRow":
				appInsert = insert
			default:
				t.Fatalf("unexpected ClickHouse query=%q body=%s", insert.query, insert.body)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for ClickHouse inserts")
		}
	}
	insert := requestInsert
	if insert.err != nil {
		t.Fatalf("read ClickHouse insert: %v", insert.err)
	}
	testkit.Requiref(t, !(insert.method != http.MethodPost || insert.contentType != "application/json"), "unexpected ClickHouse request method=%q content_type=%q", insert.method, insert.contentType)
	const wantQuery = "INSERT INTO fugue_observability.request_facts FORMAT JSONEachRow"
	testkit.Requiref(t, insert.query == wantQuery, "ClickHouse query=%q, want %q; body=%s", insert.query, wantQuery, insert.body)
	testkit.Requiref(t, !strings.Contains(string(insert.body), "request_fact_incomplete"), "complete request summary was rerouted as incomplete: %s", insert.body)
	var row requestFactRow
	mustNoErr(t, json.Unmarshal(bytes.TrimSpace(insert.body), &row))
	testkit.Requiref(t, !(row.AppID != "app_zero_zero_contract" ||
		row.PathTemplate != "/v1/tasks" ||
		row.StatusCode != http.StatusServiceUnavailable ||
		row.StatusClass != "5xx" ||
		row.Method != http.MethodPost ||
		row.RouteID != "/v1/tasks" ||
		row.DurationMS != 6627 ||
		row.TTFBMS != 0 ||
		!row.Streaming), "sample-app request summary fields were not preserved in request_facts: %+v", row)
	testkit.Requiref(t, strings.Contains(row.SummaryJSON, `"ttftMs":240`), "sample-app TTFT was not preserved with its real semantics: %s", row.SummaryJSON)
	if appInsert.err != nil {
		t.Fatalf("read admission app_events insert: %v", appInsert.err)
	}
	var appRow appEventRow
	mustNoErr(t, json.Unmarshal(bytes.TrimSpace(appInsert.body), &appRow))
	testkit.Requiref(t, !(appRow.EventType != "large_body_admission_decision" ||
		appRow.AppID != "app_ember_contract" ||
		appRow.Severity != "warning"), "admission decision was not preserved in app_events: %+v", appRow)
	for _, value := range []string{
		"claim_contract",
		"lease_contract",
		"lease_holder_contract",
		"request_rejected_contract",
		"trace_rejected_contract",
		"request_holder_contract",
		"trace_holder_contract",
		"large_body_capacity_exhausted",
	} {
		testkit.Requiref(t, strings.Contains(appRow.AttributesJSON, value), "admission app_events row lost %q: %s", value, appRow.AttributesJSON)
	}
}

func TestOTLPHTTPReceiverParsesStructuredJSONMetrics(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        4,
		MaxPayloadBytes:  4096,
		MemoryLimitBytes: 4096,
	}, nil)
	payload := bytes.NewBufferString(`{
		"metric": "app_inflight_requests",
		"value": 7,
		"attributes": {
			"tenant_id": "tenant_123",
			"project_id": "project_123",
			"app_id": "app_123",
			"runtime_id": "runtime_123",
			"component": "pilot",
			"trace_id": "trace-high-cardinality"
		}
	}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/metrics", payload)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	pipeline.HandleOTLPHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusAccepted, "expected 202, got %d body=%s", rec.Code, rec.Body.String())
	event := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, event.Kind == EventKindMetric, "expected metric event, got %+v", event)
	for key, want := range map[string]string{
		"metric":     "app_inflight_requests",
		"value":      "7",
		"tenant_id":  "tenant_123",
		"project_id": "project_123",
		"app_id":     "app_123",
		"runtime_id": "runtime_123",
		"component":  "pilot",
	} {
		if got := event.Attributes[key]; got != want {
			t.Fatalf("expected %s=%q, got %q in %+v", key, want, got, event.Attributes)
		}
	}
	if _, ok := event.Attributes["trace_id"]; ok {
		t.Fatalf("metric retained high-cardinality trace_id: %+v", event.Attributes)
	}
}

func TestOTLPHTTPReceiverRejectsLargePayload(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        4,
		MaxPayloadBytes:  8,
		MemoryLimitBytes: 4096,
	}, nil)
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(`{"too":"large"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	pipeline.HandleOTLPHTTP(rec, req)
	testkit.Requiref(t, rec.Code == http.StatusRequestEntityTooLarge, "expected 413, got %d", rec.Code)
	testkit.Require(t, pipeline.Snapshot().Dropped != 0, "expected dropped counter to increase")
}

func TestPrometheusScrapeCreatesMetricEvent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("# HELP demo demo\n# TYPE demo counter\ndemo_total{trace_id=\"x\"} 1\nother 2\n"))
	}))
	defer server.Close()

	pipeline := NewPipeline(Config{
		Enabled:              true,
		QueueSize:            4,
		MemoryLimitBytes:     4096,
		PrometheusScrapeURLs: []string{server.URL},
		ScrapeInterval:       time.Hour,
		MaxPayloadBytes:      1024,
	}, nil)
	pipeline.ctx = context.Background()
	pipeline.scrapePrometheusOnce(server.URL)

	event := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, !(event.Kind != EventKindMetric || event.Attributes["sample_count"] != "2"), "unexpected scrape event: %+v", event)
	if pipeline.Snapshot().PrometheusScrapes != 1 {
		t.Fatalf("expected scrape counter to increase: %+v", pipeline.Snapshot())
	}
}

func TestEventFromLogLineDropsStructuredSecrets(t *testing.T) {
	line, err := json.Marshal(map[string]any{
		"message":       "request finished token=secret",
		"level":         "info",
		"Authorization": "Bearer secret",
	})
	mustNoErr(t, err)
	event, redacted := EventFromLogLine("unit", string(line))
	testkit.Require(t, redacted != 0, "expected redaction")
	if _, ok := event.Attributes["Authorization"]; ok {
		t.Fatalf("secret field was retained: %+v", event.Attributes)
	}
	testkit.Requiref(t, event.Attributes["level"] == "info", "expected level attr to remain: %+v", event.Attributes)
	testkit.Requiref(t, !strings.Contains(event.Message, "secret"), "message was not redacted: %q", event.Message)
}

type byteBoundTestExporter struct{ batches chan []Event }

func (e byteBoundTestExporter) Name() string { return "test" }
func (e byteBoundTestExporter) Export(_ context.Context, events []Event) error {
	e.batches <- append([]Event(nil), events...)
	return nil
}
func TestBatchExporterFlushesByBytesBeforeRecordLimit(t *testing.T) {
	p := NewPipeline(Config{Enabled: true, QueueSize: 32, BatchSize: 16, MemoryLimitBytes: 32 << 10}, nil)
	exporter := byteBoundTestExporter{batches: make(chan []Event, 10)}
	p.exporter = exporter
	mustNoErr(t, p.Start(t.Context()))
	defer p.Stop(context.Background())
	for i := 0; i < 8; i++ {
		testkit.Require(t, p.Ingest(t.Context(), Event{Kind: EventKindLog, Message: strings.Repeat("x", 2100)}), "fixture rejected")
	}
	received := 0
	for received < 8 {
		select {
		case batch := <-exporter.batches:
			size := 0
			for _, e := range batch {
				b, _ := json.Marshal(e)
				size += len(b)
			}
			if size > 8192 || len(batch) >= 16 {
				t.Fatalf("byte limit exceeded: %d bytes, %d events", size, len(batch))
			}
			received += len(batch)
		case <-time.After(3 * time.Second):
			t.Fatal("batch did not flush")
		}
	}
}

func TestReplayableAdmissionPreservesCapacityAndDoesNotReportLoss(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{"slots", Config{Enabled: true, QueueSize: 8, MemoryLimitBytes: 1 << 20}},
		{"bytes", Config{Enabled: true, QueueSize: 100, MemoryLimitBytes: 4096}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewPipeline(tc.cfg, nil)
			event := Event{Kind: EventKindLog, Source: "cursor", Message: strings.Repeat("pending", 60)}
			for i := 0; i < 1000 && p.ingest(t.Context(), event, true); i++ {
			}
			testkit.Require(t, !(p.kubernetesLogAdmissionDeferred.Load() != 1 || p.dropped.Load() != 0 || p.lastErrorString() != ""), "replayable admission reported a loss")
			beforeBytes, beforeSlots := p.queuedBytes.Load(), p.ordinaryQueuedSlots.Load()
			testkit.Require(t, !(p.ingest(t.Context(), event, true) || p.queuedBytes.Load() != beforeBytes || p.ordinaryQueuedSlots.Load() != beforeSlots), "deferral leaked reservations")
			testkit.Require(t, !(!p.Ingest(t.Context(), event) || p.dropped.Load() != 0), "cursor catch-up consumed the live-input headroom")
			for i := 0; i < 1000 && p.Ingest(t.Context(), event); i++ {
			}
			testkit.Require(t, p.dropped.Load() == 1, "live admission no longer reports actual loss")
			for len(p.queue) > 0 {
				q := <-p.queue
				p.queuedBytes.Add(-int64(len(q.payload)))
				p.ordinaryQueuedSlots.Add(-1)
				p.queueDepth.Add(-1)
			}
			testkit.Require(t, !(!p.ingest(t.Context(), event, true) || p.dropped.Load() != 1), "record did not resume after capacity returned")
		})
	}
}
