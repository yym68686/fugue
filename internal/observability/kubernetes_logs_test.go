package observability

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestKubernetesLogCollectorInjectsIdentityAndDeduplicates(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:                       true,
		QueueSize:                     4,
		MemoryLimitBytes:              4096,
		KubernetesLogsEnabled:         true,
		KubernetesLogMaxLinesPerCycle: 10,
		MaxPayloadBytes:               1024,
	}, nil)
	pipeline.ctx = context.Background()
	collector := newKubernetesLogCollectorWithClient(pipeline, nil)
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "fg-tenant",
			Name:      "demo-abc",
			Labels: map[string]string{
				kubernetesLabelFugueTenantID:  "tenant_123",
				kubernetesLabelFugueProjectID: "project_123",
				kubernetesLabelFugueAppID:     "app_123",
				kubernetesLabelComponent:      "runtime",
			},
		},
	}
	line := "2026-06-06T01:02:03Z request finished\n"

	if got := collector.ingestLogStream(context.Background(), strings.NewReader(line), pod, "app", 10); got != 1 {
		t.Fatalf("expected one ingested line, got %d", got)
	}
	if got := collector.ingestLogStream(context.Background(), strings.NewReader(line), pod, "app", 10); got != 0 {
		t.Fatalf("expected duplicate line to be skipped, got %d", got)
	}
	event := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, !(event.Timestamp.IsZero() || event.Timestamp.Format(time.RFC3339) != "2026-06-06T01:02:03Z"), "expected Kubernetes timestamp to be preserved, got %s", event.Timestamp)
	for key, want := range map[string]string{
		"namespace":  "fg-tenant",
		"pod":        "demo-abc",
		"container":  "app",
		"tenant_id":  "tenant_123",
		"project_id": "project_123",
		"app_id":     "app_123",
		"component":  "runtime",
	} {
		if got := event.Attributes[key]; got != want {
			t.Fatalf("expected %s=%q, got %q in %+v", key, want, got, event.Attributes)
		}
	}
	testkit.Requiref(t, event.Message == "request finished", "unexpected message: %q", event.Message)
	if pipeline.Snapshot().KubernetesLogLines != 1 {
		t.Fatalf("expected Kubernetes line counter to increase: %+v", pipeline.Snapshot())
	}
}

func TestKubernetesLogDeduperStoresFixedHashesWithinTheConfiguredBound(t *testing.T) {
	collector := newKubernetesLogCollectorWithClient(NewPipeline(Config{KubernetesLogMaxLinesPerCycle: 100000}, nil), nil)
	testkit.Requiref(t, collector.deduper.maxSize == 40000, "deduper did not enforce its absolute entry bound: %d", collector.deduper.maxSize)
	deduper := newLogLineDeduper(2)
	now := time.Now().UTC()
	for index, message := range []string{"one", "two", "three"} {
		key := kubernetesLogDedupKey("ns", "pod", "container", now.Add(time.Duration(index)*time.Second), message)
		testkit.Requiref(t, !deduper.Seen(key, now), "fresh fixed hash was treated as duplicate: %x", key)
	}
	testkit.Requiref(t, len(deduper.seen) <= 2, "deduper exceeded its fixed entry bound: %d", len(deduper.seen))
}

func TestKubernetesLogNamespaceFilter(t *testing.T) {
	exact := []string{"fugue-system"}
	prefixes := []string{"fg-"}
	for _, namespace := range []string{"fugue-system", "fg-tenant"} {
		testkit.Requiref(t, kubernetesLogNamespaceAllowed(namespace, exact, prefixes), "expected namespace %q to be allowed", namespace)
	}
	testkit.Require(t, !kubernetesLogNamespaceAllowed("kube-system", exact, prefixes), "expected kube-system to be filtered")
}

func TestKubernetesLogAttributesUseOwnerAppForBackingService(t *testing.T) {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "fg-tenant",
			Name:      "postgres-1",
			Labels: map[string]string{
				kubernetesLabelFugueTenantID:      "tenant_123",
				kubernetesLabelFugueProjectID:     "project_123",
				kubernetesLabelFugueOwnerAppID:    "app_123",
				kubernetesLabelBackingServiceType: "postgres",
			},
		},
	}
	attrs := kubernetesLogAttributes(pod, "postgres")
	testkit.Requiref(t, !(attrs["app_id"] != "app_123" || attrs["component"] != "postgres"), "expected owner app and component attrs, got %+v", attrs)
}

func TestKubernetesContainerHasLogsIncludesTerminatedContainers(t *testing.T) {
	pod := corev1.Pod{
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "app",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{Reason: "Completed"},
					},
				},
			},
		},
	}
	testkit.Require(t, kubernetesContainerHasLogs(pod, "app"), "expected terminated container logs to remain eligible for collection")
}

func TestKubernetesLogCollectorStreamsTheBoundedTailWithoutRetainingACycle(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:                       true,
		QueueSize:                     4,
		MemoryLimitBytes:              4096,
		KubernetesLogsEnabled:         true,
		KubernetesLogMaxLinesPerCycle: 2,
		MaxPayloadBytes:               1024,
	}, nil)
	pipeline.ctx = context.Background()
	collector := newKubernetesLogCollectorWithClient(pipeline, nil)
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "fg-tenant",
			Name:      "demo-abc",
		},
	}
	lines := strings.Join([]string{
		"2026-06-06T01:02:03Z keep-one",
		"2026-06-06T01:02:04Z keep-two",
	}, "\n") + "\n"

	if got := collector.ingestLogStream(context.Background(), strings.NewReader(lines), pod, "app", 2); got != 2 {
		t.Fatalf("expected two ingested lines, got %d", got)
	}
	first := mustReadQueuedEvent(t, pipeline)
	second := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, !(first.Message != "keep-one" || second.Message != "keep-two"), "expected newest capped lines to be ingested in order, got %q then %q", first.Message, second.Message)
}

func TestKubernetesLogTailLinesForRequestUsesFairShareCap(t *testing.T) {
	cfg := Config{KubernetesLogTailLines: 2000}
	if got := kubernetesLogTailLinesForRequest(cfg, 125); got != 125 {
		t.Fatalf("expected request TailLines to use fair-share cap, got %d", got)
	}
	if got := kubernetesLogTailLinesForRequest(cfg, 5000); got != 2000 {
		t.Fatalf("expected request TailLines to keep configured cap, got %d", got)
	}
	if got := kubernetesLogTailLinesForRequest(Config{}, 3); got != 3 {
		t.Fatalf("expected default TailLines to still respect maxLines, got %d", got)
	}
	if got := kubernetesLogTailLinesForRequest(cfg, 0); got != 0 {
		t.Fatalf("expected zero maxLines to disable log request, got %d", got)
	}
}

func TestKubernetesLogCollectorClassifiesPriorityFactsInTheSinglePass(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:                       true,
		QueueSize:                     4,
		MemoryLimitBytes:              4096,
		KubernetesLogsEnabled:         true,
		KubernetesLogMaxLinesPerCycle: 3,
		MaxPayloadBytes:               2048,
	}, nil)
	pipeline.ctx = context.Background()
	collector := newKubernetesLogCollectorWithClient(pipeline, nil)
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "fg-tenant",
			Name:      "edge-abc",
		},
	}
	lines := strings.Join([]string{
		`2026-06-06T01:02:01Z {"event_type":"request_fact","trace_id":"trace_123","request_id":"req_123","summary_json":"{\"edge_request_id\":\"edge_req_123\"}"}`,
		"2026-06-06T01:02:02Z noisy-one",
		"2026-06-06T01:02:03Z noisy-two",
	}, "\n") + "\n"

	if got := collector.ingestLogStream(context.Background(), strings.NewReader(lines), pod, "edge", 3); got != 3 {
		t.Fatalf("expected all three single-pass records, got %d", got)
	}
	first := mustReadQueuedEvent(t, pipeline)
	second := mustReadQueuedEvent(t, pipeline)
	third := mustReadQueuedEvent(t, pipeline)
	testkit.Requiref(t, !(first.Attributes["event_type"] != "request_fact" || first.Attributes["trace_id"] != "trace_123"), "expected priority request_fact first, got %+v", first)
	testkit.Requiref(t, !(second.Message != "noisy-one" || third.Message != "noisy-two"), "single-pass log order drifted: second=%q third=%q", second.Message, third.Message)
	if pipeline.Snapshot().KubernetesPriorityLines != 1 {
		t.Fatalf("priority classification counter drifted: %+v", pipeline.Snapshot())
	}
}

func TestKubernetesLogCollectorSinglePassPreservesStructuredPriorityFacts(t *testing.T) {
	pipeline := NewPipeline(Config{
		Enabled:          true,
		QueueSize:        8,
		MemoryLimitBytes: 8192,
		MaxPayloadBytes:  2048,
	}, nil)
	pipeline.ctx = context.Background()
	collector := newKubernetesLogCollectorWithClient(pipeline, nil)
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fugue-system", Name: "edge-worker-a"}}
	lines := strings.Join([]string{
		"2026-06-06T01:02:00Z noisy edge request text",
		`2026-06-06T01:02:01Z {"event_type":"request_fact","trace_id":"trace_webhook","request_id":"req_webhook","path_template":"/v1","summary_json":"{\"path\":\"/v1/webhook/provider\"}"}`,
		"2026-06-06T01:02:02Z another noisy edge request text",
		`2026-06-06T01:02:03Z {"event_type":"request_fact","trace_id":"trace_status","request_id":"req_status","path_template":"/v1","summary_json":"{\"path\":\"/v1/billing/topup/status?...\"}"}`,
		`2026-06-06T01:02:04Z 2026/06/06 01:02:04 {"event_type":"edge_route_decision","decision_id":"decision_123","bundle_version":"bundle_123","route_generation":"route_123"}`,
	}, "\n") + "\n"

	result := collector.ingestLogStreamResult(context.Background(), strings.NewReader(lines), pod, "edge", 10)
	testkit.Requiref(t, !(result.scanned != 5 || result.ingested != 5), "expected one pass to ingest five scanned lines, got %+v", result)
	events := make([]Event, 0, 5)
	for range 5 {
		events = append(events, mustReadQueuedEvent(t, pipeline))
	}
	testkit.Requiref(t, !(events[1].Attributes["trace_id"] != "trace_webhook" || events[3].Attributes["trace_id"] != "trace_status"), "unexpected priority facts: %+v", events)
	if events[4].Attributes["event_type"] != "edge_route_decision" || events[4].Attributes["decision_id"] != "decision_123" {
		t.Fatalf("route decision material was not classified: %+v", events[4])
	}
	if pipeline.Snapshot().KubernetesPriorityLines != 3 {
		t.Fatalf("expected three priority facts from one pass: %+v", pipeline.Snapshot())
	}
}

func TestEventFromLogLineParsesExactGoLoggerPrefixForDecisionMaterial(t *testing.T) {
	t.Parallel()
	event, redacted := EventFromLogLine("api", `2026/08/01 00:33:31.416123 {"event_type":"edge_route_decision","decision_id":"decision_123","bundle_version":"bundle_123","route_generation":"route_123"}`)
	testkit.Requiref(t, !(redacted != 0 || event.Attributes["event_type"] != "edge_route_decision" || event.Attributes["decision_id"] != "decision_123"), "Go logger prefix hid structured decision material: redacted=%d event=%+v", redacted, event)
	if _, ok := structuredLogJSONPayload(`not-a-go-prefix {"event_type":"edge_route_decision"}`); ok {
		t.Fatal("arbitrary log prefixes must not be treated as trusted structured events")
	}
}

func TestKubernetesLogPriorityTargetUsesExplicitDataPlaneMetadata(t *testing.T) {
	priority := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{kubernetesLabelRolloutSubsystem: kubernetesPublicDataPlane}}}
	testkit.Require(t, kubernetesLogPriorityTarget(kubernetesLogTarget{pod: priority, container: "edge"}), "expected public data-plane pod to use the priority collector")
	normal := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{kubernetesLabelComponent: "runtime"}}}
	testkit.Require(t, !kubernetesLogPriorityTarget(kubernetesLogTarget{pod: normal, container: "app"}), "ordinary runtime pod must remain on the standard collector only")
	testkit.Require(t, !kubernetesLogPriorityTarget(kubernetesLogTarget{pod: priority, container: "caddy"}), "non-producing data-plane sidecars must not consume the priority line budget")
	api := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{kubernetesLabelComponent: "api"}}}
	testkit.Require(t, kubernetesLogPriorityTarget(kubernetesLogTarget{pod: api, container: "api"}), "expected control-plane decision producer to use the priority collector")
	testkit.Require(t, !kubernetesLogPriorityTarget(kubernetesLogTarget{pod: api, container: "sidecar"}), "API sidecars must not consume the decision-material priority budget")
}

func TestKubernetesLogPriorityFairShareIsIndependentFromClusterPodCount(t *testing.T) {
	pipeline := NewPipeline(Config{
		KubernetesLogTailLines:        2000,
		KubernetesLogMaxLinesPerCycle: 20000,
	}, nil)
	collector := newKubernetesLogCollectorWithClient(pipeline, nil)
	if got := collector.kubernetesLogLinesPerContainer(600); got != 34 {
		t.Fatalf("expected cluster-wide fair share of 34 lines, got %d", got)
	}
	if got := collector.kubernetesLogLinesPerContainer(6); got != 2000 {
		t.Fatalf("expected six priority targets to retain the full 2000-line tail, got %d", got)
	}
	pipeline.kubernetesPriorityLines.Store(12)
	pipeline.kubernetesPriorityTruncations.Store(1)
	pipeline.kubernetesPriorityTargets.Store(6)
	metrics := pipeline.PrometheusMetrics()
	for _, want := range []string{
		"fugue_telemetry_pipeline_kubernetes_priority_log_lines_total 12",
		"fugue_telemetry_pipeline_kubernetes_priority_log_truncations_total 1",
		"fugue_telemetry_pipeline_kubernetes_priority_log_targets 6",
	} {
		testkit.Requiref(t, strings.Contains(metrics, want), "expected priority collector metric %q, got:\n%s", want, metrics)
	}
}

func TestBenignKubernetesLogReadErrorsAreIgnored(t *testing.T) {
	for _, message := range []string{
		`pods "old-pod" not found`,
		`container "app" in pod "old-pod" is terminated`,
		`container "app" is waiting to start`,
	} {
		testkit.Requiref(t, isBenignKubernetesLogReadError(errString(message)), "expected benign error to be recognized: %s", message)
	}
}

type errString string

func (e errString) Error() string {
	return string(e)
}
