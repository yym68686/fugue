package observability

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
)

type EventKind string

const (
	EventKindLog    EventKind = "log"
	EventKindMetric EventKind = "metric"
	EventKindSpan   EventKind = "span"
)

type Event struct {
	Timestamp  time.Time         `json:"timestamp"`
	Kind       EventKind         `json:"kind"`
	Source     string            `json:"source"`
	Message    string            `json:"message,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// queuedEvent owns the exact compact bytes retained by the in-memory queue.
// Keeping the map-rich Event outside the queue makes MemoryLimitBytes a real
// retained-payload bound instead of an estimate of Go heap usage.
type queuedEvent struct {
	payload  []byte
	critical bool
	delivery *logDeliveryReceipt
	localCRI bool
}

const telemetryCriticalQueueReserveDivisor int64 = 10
const telemetryReplayQueueReserveDivisor int64 = 8

type PipelineSnapshot struct {
	Enabled                       bool   `json:"enabled"`
	Running                       bool   `json:"running"`
	QueueDepth                    int64  `json:"queue_depth"`
	QueuedBytes                   int64  `json:"queued_bytes"`
	Received                      uint64 `json:"received"`
	Exported                      uint64 `json:"exported"`
	Dropped                       uint64 `json:"dropped"`
	Redacted                      uint64 `json:"redacted"`
	Batches                       uint64 `json:"batches"`
	ExportErrors                  uint64 `json:"export_errors"`
	RuntimeLogLines               uint64 `json:"runtime_log_lines"`
	RuntimeLogErrors              uint64 `json:"runtime_log_errors"`
	KubernetesLogLines            uint64 `json:"kubernetes_log_lines"`
	KubernetesLogErrors           uint64 `json:"kubernetes_log_errors"`
	KubernetesLogPods             int64  `json:"kubernetes_log_pods"`
	KubernetesPriorityLines       uint64 `json:"kubernetes_priority_log_lines"`
	KubernetesPriorityTruncations uint64 `json:"kubernetes_priority_log_truncations"`
	KubernetesPriorityTargets     int64  `json:"kubernetes_priority_log_targets"`
	PrometheusScrapes             uint64 `json:"prometheus_scrapes"`
	PrometheusScrapeErrors        uint64 `json:"prometheus_scrape_errors"`
	OTLPRequests                  uint64 `json:"otlp_requests"`
	OTLPBytes                     uint64 `json:"otlp_bytes"`
	QuotaDropped                  uint64 `json:"quota_dropped"`
	EdgeRouteDecisionEvents       uint64 `json:"edge_route_decision_events"`
	EdgeRouteDecisionDrops        uint64 `json:"edge_route_decision_drops"`
	EdgeRoutePersistenceErrors    uint64 `json:"edge_route_decision_persistence_errors"`
	EdgeRouteMissingLinks         int64  `json:"edge_route_decision_missing_links"`
	EdgeRouteLinkChecks           uint64 `json:"edge_route_decision_link_checks"`
	EdgeRouteLinkAlerts           uint64 `json:"edge_route_decision_link_alerts"`
	EdgeRouteLinkErrors           uint64 `json:"edge_route_decision_link_errors"`
	LastError                     string `json:"last_error,omitempty"`
	RuntimeLogPipelineCount       int    `json:"runtime_log_pipeline_count"`
	KubernetesLogPipeline         bool   `json:"kubernetes_log_pipeline"`
	PrometheusScrapeCount         int    `json:"prometheus_scrape_count"`
}

type Exporter interface {
	Name() string
	Export(context.Context, []Event) error
}

type NoopExporter struct{}

func (NoopExporter) Name() string {
	return "noop"
}

func (NoopExporter) Export(context.Context, []Event) error {
	return nil
}

type telemetryQuotaBucket struct {
	WindowStart time.Time
	Count       int
}

type telemetryTenantMeter struct {
	Received     uint64
	Dropped      uint64
	QuotaDropped uint64
}

type telemetryTenantMeterSnapshot struct {
	TenantID     string
	Received     uint64
	Dropped      uint64
	QuotaDropped uint64
}

type Pipeline struct {
	exportObservations              exportObservations
	sourceObservationMu             sync.Mutex
	sourceObservations              map[string]logSourceObservation
	sourceObservationEvicted        uint64
	sourceObservationCycle          logCycleObservation
	sourceInventoryObservedAt       time.Time
	sourceInventoryTargetCount      int
	sourceGapReceipts               []logGapObservation
	sourceGapReceiptTotal           uint64
	sourceGapReceiptEvicted         uint64
	sourceCheckpoint                logCheckpointObservation
	kubernetesLogCycleMillis        atomic.Int64
	kubernetesLogBacklogMillis      atomic.Int64
	kubernetesLogDeferredTargets    atomic.Int64
	kubernetesLogCursorGaps         atomic.Uint64
	kubernetesLogLocalLines         atomic.Uint64
	kubernetesLogAPILines           atomic.Uint64
	kubernetesLogRotationReplays    atomic.Uint64
	kubernetesLogBackoffSkips       atomic.Uint64
	kubernetesLogBackoffNodes       atomic.Int64
	kubernetesLogAdmissionDeferred  atomic.Uint64
	kubernetesLogDiscoveryComplete  atomic.Int64
	kubernetesLogUnchangedDiskSaves atomic.Uint64
	kubernetesLogEligiblePods       atomic.Int64
	kubernetesLogEligibleTargets    atomic.Int64
	kubernetesLogUnstartedPods      atomic.Int64
	kubernetesLogSelectedPods       atomic.Int64
	kubernetesLogSelectedTargets    atomic.Int64
	kubernetesLogReads              atomic.Int64
	kubernetesLogBackoffTargets     atomic.Int64
	kubernetesLogMaxWaitMillis      atomic.Int64

	cfg                    Config
	logger                 *log.Logger
	queue                  chan queuedEvent
	exporter               Exporter
	httpClient             *http.Client
	logSpool               atomic.Pointer[logSpool]
	logSpoolWake           chan struct{}
	logSpoolQueue          chan queuedEvent
	logSpoolPendingBytes   atomic.Int64
	logSpoolPendingBatches atomic.Int64
	logSpoolPersistedLines atomic.Uint64
	logSpoolConfirmedLines atomic.Uint64
	logSpoolAppendErrors   atomic.Uint64
	logSpoolDrainErrors    atomic.Uint64

	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	running bool

	quotaMu            sync.Mutex
	tenantQuotaBuckets map[string]telemetryQuotaBucket
	appQuotaBuckets    map[string]telemetryQuotaBucket
	meterMu            sync.Mutex
	tenantMeters       map[string]telemetryTenantMeter

	queueDepth                    atomic.Int64
	queuedBytes                   atomic.Int64
	ordinaryQueuedSlots           atomic.Int64
	received                      atomic.Uint64
	exported                      atomic.Uint64
	dropped                       atomic.Uint64
	redacted                      atomic.Uint64
	quotaDropped                  atomic.Uint64
	batches                       atomic.Uint64
	exportErrors                  atomic.Uint64
	runtimeLogLines               atomic.Uint64
	runtimeLogErrors              atomic.Uint64
	kubernetesLogLines            atomic.Uint64
	kubernetesLogErrors           atomic.Uint64
	kubernetesLogPods             atomic.Int64
	kubernetesPriorityLines       atomic.Uint64
	kubernetesPriorityTruncations atomic.Uint64
	kubernetesPriorityTargets     atomic.Int64
	prometheusScrapes             atomic.Uint64
	prometheusScrapeErrors        atomic.Uint64
	otlpRequests                  atomic.Uint64
	otlpBytes                     atomic.Uint64
	lastError                     atomic.Value
	edgeRouteDecisionEvents       atomic.Uint64
	edgeRouteDecisionDrops        atomic.Uint64
	edgeRoutePersistenceErrors    atomic.Uint64
	edgeRouteMissingLinks         atomic.Int64
	edgeRouteLinkChecks           atomic.Uint64
	edgeRouteLinkAlerts           atomic.Uint64
	edgeRouteLinkErrors           atomic.Uint64
}

func NewPipeline(cfg Config, logger *log.Logger) *Pipeline {
	cfg = cfg.Normalize()
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	httpClient := &http.Client{
		Timeout: cfg.ExportTimeout,
	}
	p := &Pipeline{
		cfg:                cfg,
		logger:             logger,
		queue:              make(chan queuedEvent, cfg.QueueSize),
		httpClient:         httpClient,
		tenantQuotaBuckets: map[string]telemetryQuotaBucket{},
		appQuotaBuckets:    map[string]telemetryQuotaBucket{},
		tenantMeters:       map[string]telemetryTenantMeter{},
	}
	p.exporter = newConfiguredObservedExporter(cfg, httpClient, &p.exportObservations)
	return p
}

func (p *Pipeline) Start(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running {
		return nil
	}
	if !p.cfg.Enabled {
		return nil
	}
	if err := p.cfg.Validate(); err != nil {
		p.recordError(err)
		return err
	}
	if p.cfg.KubernetesLogSpoolDirectory != "" {
		p.logSpoolWake = make(chan struct{}, 1)
	}
	if p.cfg.KubernetesLogSpoolWrite {
		p.logSpoolQueue = make(chan queuedEvent, p.cfg.BatchSize)
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	p.running = true

	p.wg.Add(1)
	go p.runBatchExporter()
	if p.logSpoolWake != nil {
		p.wg.Add(1)
		go p.runLogSpoolDrain()
	}
	if p.logSpoolQueue != nil {
		p.wg.Add(1)
		go p.runLogSpoolWriter()
	}

	for _, path := range p.cfg.RuntimeLogPaths {
		path := path
		p.wg.Add(1)
		go p.runRuntimeLogTail(path)
	}
	if p.cfg.KubernetesLogsEnabled {
		p.wg.Add(1)
		go p.runKubernetesLogCollection()
	}
	if strings.TrimSpace(p.cfg.ClickHouseDSN) != "" {
		p.wg.Add(1)
		go p.runEdgeRouteDecisionLinkChecks()
	}
	for _, scrapeURL := range p.cfg.PrometheusScrapeURLs {
		scrapeURL := scrapeURL
		p.wg.Add(1)
		go p.runPrometheusScrape(scrapeURL)
	}
	return nil
}

func (p *Pipeline) Stop(ctx context.Context) error {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return nil
	}
	p.cancel()
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	p.mu.Unlock()

	select {
	case <-done:
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.running {
			p.running = false
			p.logSpoolWake, p.logSpoolQueue = nil, nil
			return p.releaseLogSpool()
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pipeline) Snapshot() PipelineSnapshot {
	p.mu.Lock()
	running := p.running
	p.mu.Unlock()
	return PipelineSnapshot{
		Enabled:                       p.cfg.Enabled,
		Running:                       running,
		QueueDepth:                    p.queueDepth.Load(),
		QueuedBytes:                   p.queuedBytes.Load(),
		Received:                      p.received.Load(),
		Exported:                      p.exported.Load(),
		Dropped:                       p.dropped.Load(),
		Redacted:                      p.redacted.Load(),
		Batches:                       p.batches.Load(),
		ExportErrors:                  p.exportErrors.Load(),
		RuntimeLogLines:               p.runtimeLogLines.Load(),
		RuntimeLogErrors:              p.runtimeLogErrors.Load(),
		KubernetesLogLines:            p.kubernetesLogLines.Load(),
		KubernetesLogErrors:           p.kubernetesLogErrors.Load(),
		KubernetesLogPods:             p.kubernetesLogPods.Load(),
		KubernetesPriorityLines:       p.kubernetesPriorityLines.Load(),
		KubernetesPriorityTruncations: p.kubernetesPriorityTruncations.Load(),
		KubernetesPriorityTargets:     p.kubernetesPriorityTargets.Load(),
		PrometheusScrapes:             p.prometheusScrapes.Load(),
		PrometheusScrapeErrors:        p.prometheusScrapeErrors.Load(),
		OTLPRequests:                  p.otlpRequests.Load(),
		OTLPBytes:                     p.otlpBytes.Load(),
		QuotaDropped:                  p.quotaDropped.Load(),
		EdgeRouteDecisionEvents:       p.edgeRouteDecisionEvents.Load(),
		EdgeRouteDecisionDrops:        p.edgeRouteDecisionDrops.Load(),
		EdgeRoutePersistenceErrors:    p.edgeRoutePersistenceErrors.Load(),
		EdgeRouteMissingLinks:         p.edgeRouteMissingLinks.Load(),
		EdgeRouteLinkChecks:           p.edgeRouteLinkChecks.Load(),
		EdgeRouteLinkAlerts:           p.edgeRouteLinkAlerts.Load(),
		EdgeRouteLinkErrors:           p.edgeRouteLinkErrors.Load(),
		LastError:                     p.lastErrorString(),
		RuntimeLogPipelineCount:       len(p.cfg.RuntimeLogPaths),
		KubernetesLogPipeline:         p.cfg.KubernetesLogsEnabled,
		PrometheusScrapeCount:         len(p.cfg.PrometheusScrapeURLs),
	}
}

func (p *Pipeline) Ingest(ctx context.Context, event Event) bool {
	return p.ingest(ctx, event, false)
}

// Replayable source records remain behind their cursor when admission is deferred.
// Live ingestion still reports capacity rejection as an actual dropped event.
func (p *Pipeline) ingest(ctx context.Context, event Event, replayable bool) bool {
	return p.ingestWithAdmission(ctx, event, replayable, nil)
}

func (p *Pipeline) ingestWithAdmission(ctx context.Context, event Event, replayable bool, admission *logAdmissionObservation) bool {
	return p.ingestWithDelivery(ctx, event, replayable, admission, nil)
}

func (p *Pipeline) ingestWithDelivery(ctx context.Context, event Event, replayable bool, admission *logAdmissionObservation, delivery *logDeliveryReceipt) bool {
	return p.ingestWithTransport(ctx, event, replayable, admission, delivery, false)
}

func (p *Pipeline) ingestWithTransport(ctx context.Context, event Event, replayable bool, admission *logAdmissionObservation, delivery *logDeliveryReceipt, localCRI bool) bool {
	event = classifyPlatformRequestFact(event)
	criticalDecisionEvidence := edgeRouteDecisionEvidenceEvent(event)
	if criticalDecisionEvidence {
		p.edgeRouteDecisionEvents.Add(1)
	}
	if !p.cfg.Enabled {
		p.observeLogAdmission(admission, "disabled", 0, 0, 0)
		p.dropped.Add(1)
		if criticalDecisionEvidence {
			p.edgeRouteDecisionDrops.Add(1)
		}
		return false
	}
	if !criticalDecisionEvidence && p.cfg.SampleRate < 1 && rand.Float64() > p.cfg.SampleRate {
		p.observeLogAdmission(admission, "sampled", 0, 0, 0)
		p.dropped.Add(1)
		return false
	}

	event, redacted := p.prepareEvent(event)
	p.redacted.Add(uint64(redacted))
	if !criticalDecisionEvidence && !p.allowWithinTelemetryQuota(event) {
		p.observeLogAdmission(admission, "quota", 0, 0, 0)
		p.dropped.Add(1)
		p.quotaDropped.Add(1)
		p.recordTenantMeter(event, "dropped")
		p.recordTenantMeter(event, "quota_dropped")
		return false
	}
	payload, err := json.Marshal(event)
	if err != nil {
		p.observeLogAdmission(admission, "encoding", 0, 0, 0)
		p.dropped.Add(1)
		p.recordTenantMeter(event, "dropped")
		p.recordError(fmt.Errorf("encode telemetry queue event: %w", err))
		if criticalDecisionEvidence {
			p.edgeRouteDecisionDrops.Add(1)
		}
		return false
	}
	queued := queuedEvent{payload: payload, critical: criticalDecisionEvidence, delivery: delivery, localCRI: localCRI && delivery != nil && event.Kind == EventKindLog}
	size := int64(len(payload))
	ordinarySlotReserved := false
	if !criticalDecisionEvidence {
		ordinaryLimit := int64(cap(p.queue))
		if ordinaryLimit >= telemetryCriticalQueueReserveDivisor {
			ordinaryLimit -= ordinaryLimit / telemetryCriticalQueueReserveDivisor
		}
		if replayable {
			// Cursor inputs can retry. Enforce live-input headroom on every
			// admission, including streams already open when a cycle fills up.
			ordinaryLimit -= ordinaryLimit / telemetryReplayQueueReserveDivisor
		}
		nextSlots := p.ordinaryQueuedSlots.Add(1)
		if nextSlots > ordinaryLimit {
			p.ordinaryQueuedSlots.Add(-1)
			p.observeLogAdmission(admission, "ordinary_slots", size, nextSlots, ordinaryLimit)
			if replayable {
				p.kubernetesLogAdmissionDeferred.Add(1)
				return false
			}
			p.dropped.Add(1)
			p.recordTenantMeter(event, "dropped")
			p.recordError(errors.New("telemetry queue reserved capacity dropped event"))
			return false
		}
		ordinarySlotReserved = true
	}
	if p.cfg.MemoryLimitBytes > 0 {
		nextSize := p.queuedBytes.Add(size)
		admissionLimit := p.cfg.MemoryLimitBytes
		if !criticalDecisionEvidence {
			admissionLimit -= p.cfg.MemoryLimitBytes / telemetryCriticalQueueReserveDivisor
			if replayable {
				admissionLimit -= admissionLimit / telemetryReplayQueueReserveDivisor
			}
		}
		if nextSize > admissionLimit {
			p.queuedBytes.Add(-size)
			if ordinarySlotReserved {
				p.ordinaryQueuedSlots.Add(-1)
			}
			p.observeLogAdmission(admission, "queued_bytes", size, nextSize, admissionLimit)
			if replayable {
				p.kubernetesLogAdmissionDeferred.Add(1)
				return false
			}
			p.dropped.Add(1)
			p.recordTenantMeter(event, "dropped")
			p.recordError(errors.New("telemetry memory limiter dropped event"))
			if criticalDecisionEvidence {
				p.edgeRouteDecisionDrops.Add(1)
			}
			return false
		}
	}

	if p.offerEvent(ctx, queued) {
		p.received.Add(1)
		p.queueDepth.Add(1)
		p.recordTenantMeter(event, "received")
		return true
	}

	if p.cfg.MemoryLimitBytes > 0 {
		p.queuedBytes.Add(-size)
	}
	if ordinarySlotReserved {
		p.ordinaryQueuedSlots.Add(-1)
	}
	reason := "queue_full"
	offerErr := ctx.Err()
	if offerErr != nil {
		reason = "context_canceled"
		if errors.Is(offerErr, context.DeadlineExceeded) {
			reason = "context_deadline"
		}
	} else {
		offerErr = errors.New("telemetry queue full")
	}
	p.observeLogAdmission(admission, reason, size, 0, 0)
	if replayable {
		p.kubernetesLogAdmissionDeferred.Add(1)
		return false
	}
	p.dropped.Add(1)
	p.recordTenantMeter(event, "dropped")
	p.recordError(offerErr)
	if criticalDecisionEvidence {
		p.edgeRouteDecisionDrops.Add(1)
	}
	return false
}

func (p *Pipeline) offerEvent(ctx context.Context, queued queuedEvent) bool {
	queue := p.queue
	if queued.localCRI && p.cfg.KubernetesLogSpoolWrite && len(queued.payload)+2 <= logSpoolMaxBatch {
		// The local writer holds one batch while it persists the previous
		// batch. Keep the existing slot and byte reservation until it can
		// accept this record, bounded by the cursor's read deadline.
		queue = p.logSpoolQueue
		if _, bounded := ctx.Deadline(); bounded && queue != nil {
			select {
			case queue <- queued:
				return true
			case <-ctx.Done():
				return false
			}
		}
	}
	// Live input and callers without a deadline must never wait for a consumer.
	select {
	case queue <- queued:
		return true
	case <-ctx.Done():
		return false
	default:
		return false
	}
}

func (p *Pipeline) HandleOTLPHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	kind := otlpPathKind(r.URL.Path)
	if kind == "" {
		http.NotFound(w, r)
		return
	}
	p.otlpRequests.Add(1)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, p.cfg.MaxPayloadBytes))
	if err != nil {
		p.dropped.Add(1)
		p.recordError(fmt.Errorf("read OTLP payload: %w", err))
		writePipelineJSON(w, http.StatusRequestEntityTooLarge, map[string]string{
			"status": "rejected",
			"reason": "payload too large",
		})
		return
	}
	p.otlpBytes.Add(uint64(len(body)))
	if !json.Valid(body) && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "json") {
		p.dropped.Add(1)
		p.recordError(errors.New("invalid OTLP JSON payload"))
		writePipelineJSON(w, http.StatusBadRequest, map[string]string{
			"status": "rejected",
			"reason": "invalid JSON payload",
		})
		return
	}

	events, redacted := eventsFromOTLPJSON(kind, r.URL.Path, r.Header.Get("Content-Type"), body, time.Now().UTC())
	if len(events) == 0 {
		var structuredEvents []Event
		var structuredRedacted int
		structuredEvents, structuredRedacted = eventsFromStructuredTelemetryJSON(kind, r.URL.Path, r.Header.Get("Content-Type"), body, time.Now().UTC())
		if len(structuredEvents) > 0 {
			events = structuredEvents
			redacted += structuredRedacted
		}
	}
	p.redacted.Add(uint64(redacted))
	if len(events) == 0 {
		events = []Event{{
			Timestamp: time.Now().UTC(),
			Kind:      kind,
			Source:    "otlp_http",
			Message:   "otlp payload accepted",
			Attributes: map[string]string{
				"path":          r.URL.Path,
				"content_type":  r.Header.Get("Content-Type"),
				"payload_bytes": strconv.Itoa(len(body)),
			},
		}}
	}
	for _, event := range events {
		p.Ingest(r.Context(), event)
	}
	writePipelineJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (p *Pipeline) PrometheusMetrics() string {
	snap := p.Snapshot()
	var b strings.Builder
	writeMetric := func(name string, value uint64) {
		_, _ = fmt.Fprintf(&b, "%s %d\n", name, value)
	}
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_queue_depth Current telemetry queue depth.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_queue_depth gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_queue_depth %d\n", snap.QueueDepth)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_queued_bytes Approximate bytes held in the telemetry queue.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_queued_bytes gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_queued_bytes %d\n", snap.QueuedBytes)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_events_total Telemetry events observed by pipeline outcome.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_events_total counter")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_events_total{outcome=\"received\"} %d\n", snap.Received)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_events_total{outcome=\"exported\"} %d\n", snap.Exported)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_events_total{outcome=\"dropped\"} %d\n", snap.Dropped)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_events_total{outcome=\"quota_dropped\"} %d\n", snap.QuotaDropped)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_events_total{outcome=\"redacted\"} %d\n", snap.Redacted)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_tenant_events_total Telemetry events observed for platform metering. Tenant drilldown remains in ClickHouse.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_tenant_events_total counter")
	var tenantReceived, tenantDropped, tenantQuotaDropped uint64
	for _, meter := range p.tenantMeterSnapshot() {
		tenantReceived += meter.Received
		tenantDropped += meter.Dropped
		tenantQuotaDropped += meter.QuotaDropped
	}
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_tenant_events_total{outcome=\"received\"} %d\n", tenantReceived)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_tenant_events_total{outcome=\"dropped\"} %d\n", tenantDropped)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_tenant_events_total{outcome=\"quota_dropped\"} %d\n", tenantQuotaDropped)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_batches_total Export batches attempted by the telemetry pipeline.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_batches_total counter")
	writeMetric("fugue_telemetry_pipeline_batches_total", snap.Batches)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_errors_total Pipeline errors by source.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_errors_total counter")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_errors_total{source=\"export\"} %d\n", snap.ExportErrors)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_errors_total{source=\"runtime_log\"} %d\n", snap.RuntimeLogErrors)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_errors_total{source=\"kubernetes_log\"} %d\n", snap.KubernetesLogErrors)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_errors_total{source=\"prometheus_scrape\"} %d\n", snap.PrometheusScrapeErrors)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_lines_total Kubernetes pod log lines ingested by the telemetry pipeline.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_log_lines_total counter")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_cycle_seconds %f\n", float64(p.kubernetesLogCycleMillis.Load())/1000)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_backlog_max_seconds %f\n", float64(p.kubernetesLogBacklogMillis.Load())/1000)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_deferred_targets Eligible sources not visited in the last complete discovery cycle because of pod, line, queue or deadline budgets; excludes visited backoff skips.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_log_deferred_targets gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_deferred_targets %d\n", p.kubernetesLogDeferredTargets.Load())
	writeMetric("fugue_telemetry_pipeline_kubernetes_log_backoff_skips_total", p.kubernetesLogBackoffSkips.Load())
	writeMetric("fugue_telemetry_pipeline_kubernetes_log_admission_deferred_total", p.kubernetesLogAdmissionDeferred.Load())
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_backoff_nodes %d\n", p.kubernetesLogBackoffNodes.Load())
	writeMetric("fugue_telemetry_pipeline_kubernetes_log_cursor_gaps_total", p.kubernetesLogCursorGaps.Load())
	writeMetric("fugue_telemetry_pipeline_kubernetes_log_rotation_replays_total", p.kubernetesLogRotationReplays.Load())
	writeMetric("fugue_telemetry_pipeline_kubernetes_log_lines_total", snap.KubernetesLogLines)
	if p.cfg.KubernetesLogSpoolDirectory != "" {
		ready := 0
		if p.logSpool.Load() != nil {
			ready = 1
		}
		_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_node_log_spool_acquired %d\n", ready)
		_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_node_log_spool_pending_bytes %d\n", p.logSpoolPendingBytes.Load())
		_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_node_log_spool_pending_batches %d\n", p.logSpoolPendingBatches.Load())
		writeMetric("fugue_telemetry_pipeline_node_log_spool_persisted_lines_total", p.logSpoolPersistedLines.Load())
		writeMetric("fugue_telemetry_pipeline_node_log_spool_confirmed_lines_total", p.logSpoolConfirmedLines.Load())
		writeMetric("fugue_telemetry_pipeline_node_log_spool_append_errors_total", p.logSpoolAppendErrors.Load())
		writeMetric("fugue_telemetry_pipeline_node_log_spool_drain_errors_total", p.logSpoolDrainErrors.Load())
	}
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_transport_lines_total Log records admitted from each payload transport.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_log_transport_lines_total counter")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_transport_lines_total{transport=\"local_cri\"} %d\n", p.kubernetesLogLocalLines.Load())
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_transport_lines_total{transport=\"api_proxy\"} %d\n", p.kubernetesLogAPILines.Load())
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_pods All namespace/label-matched pods in the last complete discovery, including unstarted pods.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_log_pods gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_pods %d\n", snap.KubernetesLogPods)
	// Verify checkpoint progress separately from HTTP readiness. In a rolling
	// replacement the new Pod must serve OTLP before the old Pod releases the
	// collector lease, so gating readiness on ownership would deadlock rollout.
	p.sourceObservationMu.Lock()
	checkpoint := p.sourceCheckpoint
	p.sourceObservationMu.Unlock()
	if p.cfg.LogCheckpointName != "" && p.cfg.KubernetesLogsEnabled {
		writeMetric("fugue_telemetry_pipeline_kubernetes_log_checkpoint_unchanged_disk_saves_total", p.kubernetesLogUnchangedDiskSaves.Load())
		lastSaved := int64(0)
		if !checkpoint.LastSavedAt.IsZero() {
			lastSaved = checkpoint.LastSavedAt.Unix()
		}
		_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_checkpoint_last_saved_timestamp_seconds Time of the last completed checkpoint save cycle; zero before the first success.")
		_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_log_checkpoint_last_saved_timestamp_seconds gauge")
		_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_checkpoint_last_saved_timestamp_seconds %d\n", lastSaved)
	}
	for _, metric := range []struct {
		name  string
		help  string
		value int64
	}{
		{"discovery_complete", "Whether the last cycle enumerated the full pod inventory; coverage gauges retain the last complete inventory on failure.", p.kubernetesLogDiscoveryComplete.Load()},
		{"eligible_pods", "Pods with started current or previous sources still requiring collection at cycle start.", p.kubernetesLogEligiblePods.Load()},
		{"eligible_targets", "Started current or previous container sources still requiring collection at cycle start.", p.kubernetesLogEligibleTargets.Load()},
		{"unstarted_pods", "Matched pods with no started current or previous container source.", p.kubernetesLogUnstartedPods.Load()},
		{"selected_pods", "Distinct eligible pods scheduled in the last complete cycle.", p.kubernetesLogSelectedPods.Load()},
		{"selected_targets", "Eligible container sources scheduled for a first turn in the last complete cycle.", p.kubernetesLogSelectedTargets.Load()},
		{"reads", "Log stream open attempts in the last complete cycle, including bounded catch-up reads; excludes backoff skips.", p.kubernetesLogReads.Load()},
		{"node_backoff_targets", "Eligible sources on nodes currently waiting for a retry or half-open probe.", p.kubernetesLogBackoffTargets.Load()},
		{"pod_budget", "Effective maximum distinct eligible pods scheduled per cycle, not a discovery limit.", int64(p.cfg.KubernetesLogMaxPods)},
	} {
		_, _ = fmt.Fprintf(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_%s %s\n# TYPE fugue_telemetry_pipeline_kubernetes_log_%s gauge\nfugue_telemetry_pipeline_kubernetes_log_%s %d\n", metric.name, metric.help, metric.name, metric.name, metric.value)
	}
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_log_max_wait_seconds Maximum wait since an eligible source was first discovered or last attempted, including backoff.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_log_max_wait_seconds gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_log_max_wait_seconds %f\n", float64(p.kubernetesLogMaxWaitMillis.Load())/1000)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_priority_log_lines_total Priority structured data-plane log lines ingested by the shared cursor collector.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_priority_log_lines_total counter")
	writeMetric("fugue_telemetry_pipeline_kubernetes_priority_log_lines_total", snap.KubernetesPriorityLines)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_priority_log_truncations_total Priority data-plane reads deferred by source, cycle or queue admission budgets; cursor is retained.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_priority_log_truncations_total counter")
	writeMetric("fugue_telemetry_pipeline_kubernetes_priority_log_truncations_total", snap.KubernetesPriorityTruncations)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_kubernetes_priority_log_targets All eligible priority data-plane sources considered by the shared cursor collector.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_kubernetes_priority_log_targets gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_pipeline_kubernetes_priority_log_targets %d\n", snap.KubernetesPriorityTargets)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_pipeline_otlp_requests_total OTLP HTTP requests received by the telemetry pipeline.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_pipeline_otlp_requests_total counter")
	writeMetric("fugue_telemetry_pipeline_otlp_requests_total", snap.OTLPRequests)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_edge_route_decision_events_total Priority route-decision and invariant request evidence observed by the telemetry pipeline.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_edge_route_decision_events_total counter")
	writeMetric("fugue_telemetry_edge_route_decision_events_total", snap.EdgeRouteDecisionEvents)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_edge_route_decision_drops_total Priority route-decision evidence that could not enter the bounded persistence queue.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_edge_route_decision_drops_total counter")
	writeMetric("fugue_telemetry_edge_route_decision_drops_total", snap.EdgeRouteDecisionDrops)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_edge_route_decision_persistence_errors_total Priority route-decision evidence that exhausted exporter retries.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_edge_route_decision_persistence_errors_total counter")
	writeMetric("fugue_telemetry_edge_route_decision_persistence_errors_total", snap.EdgeRoutePersistenceErrors)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_edge_route_decision_missing_links Invariant request facts still missing matching persisted decision material after the grace period.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_edge_route_decision_missing_links gauge")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_edge_route_decision_missing_links %d\n", snap.EdgeRouteMissingLinks)
	_, _ = fmt.Fprintln(&b, "# HELP fugue_telemetry_edge_route_decision_link_checks_total Persistent decision-link checks by outcome.")
	_, _ = fmt.Fprintln(&b, "# TYPE fugue_telemetry_edge_route_decision_link_checks_total counter")
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_edge_route_decision_link_checks_total{outcome=\"checked\"} %d\n", snap.EdgeRouteLinkChecks)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_edge_route_decision_link_checks_total{outcome=\"alerted\"} %d\n", snap.EdgeRouteLinkAlerts)
	_, _ = fmt.Fprintf(&b, "fugue_telemetry_edge_route_decision_link_checks_total{outcome=\"error\"} %d\n", snap.EdgeRouteLinkErrors)
	return b.String()
}

func edgeRouteDecisionEvidenceEvent(event Event) bool {
	eventType := strings.ToLower(strings.TrimSpace(event.Attributes["event_type"]))
	if eventType == "edge_route_decision" || eventType == "edge_route_decision_material_missing" {
		return true
	}
	if eventType != "request_fact" && eventType != "request_summary" {
		return false
	}
	platformClass := model.NormalizePlatformErrorClass(event.Attributes["platform_error_class"])
	return model.PlatformErrorClassBlocksRelease(platformClass)
}

func classifyPlatformRequestFact(event Event) Event {
	eventType := strings.ToLower(strings.TrimSpace(event.Attributes["event_type"]))
	if eventType != "request_fact" && eventType != "request_summary" {
		return event
	}
	if event.Attributes == nil {
		return event
	}
	if raw := strings.TrimSpace(event.Attributes["platform_error_class"]); raw != "" {
		event.Attributes["platform_error_class"] = model.NormalizePlatformErrorClass(raw)
		return event
	}
	if uint16Attr(event, "status_code") < http.StatusInternalServerError {
		return event
	}
	if reason := strings.TrimSpace(event.Attributes["status_reason"]); reason != "" {
		event.Attributes["platform_error_class"] = model.PlatformErrorClassForRouteStatus(model.EdgeRouteStatusUnavailable, reason)
		return event
	}
	summary := legacyRequestFactSummary(event.Attributes["summary_json"])
	if strings.TrimSpace(event.Attributes["origin_dns_error"]) != "" || summaryString(summary, "origin_dns_error") != "" {
		event.Attributes["platform_error_class"] = model.PlatformErrorClassOriginDNS
		return event
	}
	if strings.TrimSpace(event.Attributes["origin_connect_error"]) != "" || summaryString(summary, "origin_connect_error") != "" {
		event.Attributes["platform_error_class"] = model.PlatformErrorClassOriginConnect
		return event
	}
	if boolAttr(event, "upstream_error") || strings.EqualFold(strings.TrimSpace(event.Attributes["error_type"]), "upstream_error") || summaryBool(summary, "upstream_error") {
		event.Attributes["platform_error_class"] = model.PlatformErrorClassOriginUnavailable
		return event
	}
	// A connected-origin application response is the only legacy 5xx that can
	// be proven non-platform from one explicit transport fact. All other N-1
	// omissions remain evidence_unknown and enter the priority persistence path.
	if boolAttr(event, "origin_connected", "origin_got_conn") || summaryBool(summary, "origin_connected") || summaryBool(summary, "origin_got_conn") {
		event.Attributes["platform_error_class"] = model.PlatformErrorClassOriginConnectedApp5xx
		return event
	}
	event.Attributes["platform_error_class"] = model.PlatformErrorClassEvidenceUnknown
	return event
}

func legacyRequestFactSummary(raw string) map[string]any {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var summary map[string]any
	if err := json.Unmarshal([]byte(raw), &summary); err != nil {
		return nil
	}
	return summary
}

func summaryString(summary map[string]any, key string) string {
	value, _ := summary[key].(string)
	return strings.TrimSpace(value)
}

func summaryBool(summary map[string]any, key string) bool {
	value, _ := summary[key].(bool)
	return value
}

func (p *Pipeline) IngestLogLine(ctx context.Context, source string, line string) bool {
	return p.IngestLogLineWithAttributes(ctx, source, line, nil, time.Time{})
}

func (p *Pipeline) IngestLogLineWithAttributes(ctx context.Context, source string, line string, attrs map[string]string, timestamp time.Time) bool {
	return p.ingestLogLine(ctx, source, line, attrs, timestamp, false)
}

func (p *Pipeline) ingestLogLine(ctx context.Context, source string, line string, attrs map[string]string, timestamp time.Time, replayable bool) bool {
	return p.ingestLogLineWithAdmission(ctx, source, line, attrs, timestamp, replayable, nil)
}

func (p *Pipeline) ingestLogLineWithAdmission(ctx context.Context, source string, line string, attrs map[string]string, timestamp time.Time, replayable bool, admission *logAdmissionObservation) bool {
	return p.ingestLogLineWithDelivery(ctx, source, line, attrs, timestamp, replayable, admission, nil)
}

func (p *Pipeline) ingestLogLineWithDelivery(ctx context.Context, source string, line string, attrs map[string]string, timestamp time.Time, replayable bool, admission *logAdmissionObservation, delivery *logDeliveryReceipt) bool {
	return p.ingestLogLineWithTransport(ctx, source, line, attrs, timestamp, replayable, admission, delivery, false)
}

func (p *Pipeline) ingestLogLineWithTransport(ctx context.Context, source string, line string, attrs map[string]string, timestamp time.Time, replayable bool, admission *logAdmissionObservation, delivery *logDeliveryReceipt, localCRI bool) bool {
	event, redacted := EventFromLogLine(source, line)
	p.redacted.Add(uint64(redacted))
	if !timestamp.IsZero() {
		event.Timestamp = timestamp.UTC()
	}
	if len(attrs) > 0 {
		if event.Attributes == nil {
			event.Attributes = map[string]string{}
		}
		for key, value := range attrs {
			if strings.TrimSpace(key) == "" {
				continue
			}
			event.Attributes[key] = value
		}
	}
	return p.ingestWithTransport(ctx, event, replayable, admission, delivery, localCRI)
}

func EventFromLogLine(source string, line string) (Event, int) {
	line = strings.TrimRight(line, "\r\n")
	attrs := map[string]string{}
	message := line
	redacted := 0

	var raw map[string]any
	kind := EventKindLog
	structuredPayload, structured := structuredLogJSONPayload(line)
	if structured && json.Unmarshal([]byte(structuredPayload), &raw) == nil {
		kind = eventKindFromStructuredLog(raw)
		for key, value := range raw {
			if IsSecretField(key) {
				redacted++
				continue
			}
			switch v := value.(type) {
			case string:
				if key == "message" || key == "msg" {
					if clean, changed := RedactText(v); changed {
						redacted++
						message = clean
					} else {
						message = v
					}
					continue
				}
				attrs[key] = v
			case float64, bool:
				attrs[key] = fmt.Sprint(v)
			}
		}
	} else if clean, changed := RedactText(line); changed {
		redacted++
		message = clean
	}

	return Event{
		Timestamp:  time.Now().UTC(),
		Kind:       kind,
		Source:     source,
		Message:    message,
		Attributes: attrs,
	}, redacted
}

func structuredLogJSONPayload(line string) (string, bool) {
	line = strings.TrimSpace(line)
	if strings.HasPrefix(line, "{") && json.Valid([]byte(line)) {
		return line, true
	}
	if len(line) <= len("2006/01/02 15:04:05") {
		return "", false
	}
	const goLogTimestampLength = len("2006/01/02 15:04:05")
	if _, err := time.Parse("2006/01/02 15:04:05", line[:goLogTimestampLength]); err != nil {
		return "", false
	}
	remainder := line[goLogTimestampLength:]
	if strings.HasPrefix(remainder, ".") {
		index := 1
		for index < len(remainder) && remainder[index] >= '0' && remainder[index] <= '9' {
			index++
		}
		if index == 1 {
			return "", false
		}
		remainder = remainder[index:]
	}
	remainder = strings.TrimSpace(remainder)
	if !strings.HasPrefix(remainder, "{") || !json.Valid([]byte(remainder)) {
		return "", false
	}
	return remainder, true
}

func eventKindFromStructuredLog(raw map[string]any) EventKind {
	for _, key := range []string{"kind", "event_kind"} {
		value, ok := raw[key].(string)
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(value)) {
		case string(EventKindLog):
			return EventKindLog
		case string(EventKindMetric), "metrics":
			return EventKindMetric
		case string(EventKindSpan), "trace":
			return EventKindSpan
		}
	}
	if value, ok := raw["event_type"].(string); ok {
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "request_span", "span", "trace_span":
			return EventKindSpan
		case "metric", "metrics", "metric_scrape":
			return EventKindMetric
		}
	}
	return EventKindLog
}

func (p *Pipeline) runBatchExporter() {
	defer p.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	batch := make([]Event, 0, p.cfg.BatchSize)
	var deliveries []*logDeliveryReceipt
	var batchBytes int64
	// Bound decoded batch size independently of its record count. One oversized
	// event is flushed alone; the remaining batch stays below this queue fraction.
	batchByteLimit := max(int64(1), p.cfg.MemoryLimitBytes/4)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		success := p.exportBatchResult(batch)
		for _, delivery := range deliveries {
			delivery.finish(success)
		}
		deliveries = nil
		batch = make([]Event, 0, p.cfg.BatchSize)
		batchBytes = 0
	}
	for {
		select {
		case <-p.ctx.Done():
			flush()
			return
		case queued := <-p.queue:
			p.releaseQueueReservation(queued)
			if len(batch) > 0 && batchBytes+int64(len(queued.payload)) > batchByteLimit {
				flush()
			}
			var event Event
			if err := json.Unmarshal(queued.payload, &event); err != nil {
				queued.delivery.finish(false)
				p.dropped.Add(1)
				p.recordError(fmt.Errorf("decode telemetry queue event: %w", err))
				continue
			}
			batch = append(batch, event)
			deliveries = append(deliveries, queued.delivery)
			batchBytes += int64(len(queued.payload))
			if len(batch) >= p.cfg.BatchSize || batchBytes >= batchByteLimit {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (p *Pipeline) releaseQueueReservation(queued queuedEvent) {
	p.queueDepth.Add(-1)
	p.queuedBytes.Add(-int64(len(queued.payload)))
	if !queued.critical {
		p.ordinaryQueuedSlots.Add(-1)
	}
}

func (p *Pipeline) exportBatch(batch []Event) {
	p.exportBatchResult(batch)
}

func (p *Pipeline) exportBatchResult(batch []Event) bool {
	p.batches.Add(1)

	attempts := p.cfg.RetryMaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	var err error
	if multi, ok := p.exporter.(MultiExporter); ok {
		multi.observations = &p.exportObservations
		ctx, cancel := context.WithTimeout(p.ctx, exportBatchTimeout(p.cfg.ExportTimeout, attempts, len(multi.exporters)))
		defer cancel()
		err = multi.ExportWithRetryTimeout(ctx, batch, attempts, p.cfg.ExportTimeout)
		if err == nil {
			p.exported.Add(uint64(len(batch)))
			return true
		}
	} else {
		ctx, cancel := context.WithTimeout(p.ctx, exportBatchTimeout(p.cfg.ExportTimeout, attempts, 1))
		defer cancel()
		for attempt := 1; attempt <= attempts; attempt++ {
			attemptCtx, attemptCancel := exportAttemptContext(ctx, p.cfg.ExportTimeout)
			err = p.exportObservations.export(attemptCtx, p.exporter, batch, attempt)
			attemptCancel()
			if err == nil {
				p.exported.Add(uint64(len(batch)))
				return true
			}
			if attempt < attempts {
				select {
				case <-ctx.Done():
					break
				case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
				}
			}
		}
	}
	p.exportErrors.Add(1)
	for _, event := range batch {
		if edgeRouteDecisionEvidenceEvent(event) {
			p.edgeRoutePersistenceErrors.Add(1)
		}
	}
	p.recordError(fmt.Errorf("export via %s failed: %w", p.exporter.Name(), err))
	return false
}

func exportBatchTimeout(exportTimeout time.Duration, attempts int, exporterCount int) time.Duration {
	if exportTimeout <= 0 {
		exportTimeout = DefaultExportTimeout
	}
	if attempts < 1 {
		attempts = 1
	}
	if exporterCount < 1 {
		exporterCount = 1
	}
	backoff := time.Duration(attempts*(attempts-1)/2) * 100 * time.Millisecond
	return exportTimeout*time.Duration(attempts*exporterCount) + backoff + time.Second
}

func (p *Pipeline) runRuntimeLogTail(path string) {
	defer p.wg.Done()
	file, err := os.Open(path)
	if err != nil {
		p.runtimeLogErrors.Add(1)
		p.recordError(fmt.Errorf("open runtime log %s: %w", path, err))
		return
	}
	defer file.Close()
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		p.runtimeLogErrors.Add(1)
		p.recordError(fmt.Errorf("seek runtime log %s: %w", path, err))
		return
	}
	reader := bufio.NewReader(file)
	for {
		select {
		case <-p.ctx.Done():
			return
		default:
		}
		line, err := reader.ReadString('\n')
		if err == nil {
			p.runtimeLogLines.Add(1)
			p.IngestLogLine(p.ctx, path, line)
			continue
		}
		if errors.Is(err, io.EOF) {
			time.Sleep(250 * time.Millisecond)
			continue
		}
		p.runtimeLogErrors.Add(1)
		p.recordError(fmt.Errorf("read runtime log %s: %w", path, err))
		return
	}
}

func (p *Pipeline) runPrometheusScrape(scrapeURL string) {
	defer p.wg.Done()
	p.scrapePrometheusOnce(scrapeURL)
	ticker := time.NewTicker(p.cfg.ScrapeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.scrapePrometheusOnce(scrapeURL)
		}
	}
}

func (p *Pipeline) scrapePrometheusOnce(scrapeURL string) {
	req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, scrapeURL, nil)
	if err != nil {
		p.prometheusScrapeErrors.Add(1)
		p.recordError(err)
		return
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		p.prometheusScrapeErrors.Add(1)
		p.recordError(fmt.Errorf("scrape %s: %w", scrapeURL, err))
		return
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, p.cfg.MaxPayloadBytes))
	if err != nil {
		p.prometheusScrapeErrors.Add(1)
		p.recordError(fmt.Errorf("read scrape %s: %w", scrapeURL, err))
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		p.prometheusScrapeErrors.Add(1)
		p.recordError(fmt.Errorf("scrape %s returned %s", scrapeURL, resp.Status))
		return
	}
	samples := countPrometheusSamples(body)
	p.prometheusScrapes.Add(1)
	p.Ingest(p.ctx, Event{
		Timestamp: time.Now().UTC(),
		Kind:      EventKindMetric,
		Source:    scrapeURL,
		Message:   "prometheus scrape accepted",
		Attributes: map[string]string{
			"sample_count": strconv.Itoa(samples),
		},
	})
}

func (p *Pipeline) prepareEvent(event Event) (Event, int) {
	redacted := 0
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Kind == "" {
		event.Kind = EventKindLog
	}
	event.Source = strings.TrimSpace(event.Source)
	if clean, changed := RedactText(event.Message); changed {
		redacted++
		event.Message = clean
	}
	attrs := map[string]string{}
	for key, value := range event.Attributes {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if IsSecretField(key) {
			redacted++
			continue
		}
		if event.Kind == EventKindMetric && IsDeniedMetricLabel(key) {
			redacted++
			continue
		}
		if clean, changed := RedactText(strings.TrimSpace(value)); changed {
			redacted++
			attrs[key] = clean
		} else {
			attrs[key] = strings.TrimSpace(value)
		}
	}
	for key, value := range p.cfg.Identity.Attributes() {
		if attrs[key] == "" {
			attrs[key] = value
		}
	}
	event.Attributes = attrs
	return event, redacted
}

func (p *Pipeline) allowWithinTelemetryQuota(event Event) bool {
	tenantID := strings.TrimSpace(event.Attributes["tenant_id"])
	appID := strings.TrimSpace(event.Attributes["app_id"])
	tenantLimit := 0
	if tenantID != "" {
		tenantLimit = p.cfg.TenantEventQuotaPerMinute
		if quota := p.cfg.TenantEventQuotaOverrides[tenantID]; quota > 0 {
			tenantLimit = quota
		}
	}
	appLimit := 0
	if appID != "" {
		appLimit = p.cfg.AppEventQuotaPerMinute
	}
	if tenantLimit <= 0 && appLimit <= 0 {
		return true
	}

	windowStart := time.Now().UTC().Truncate(time.Minute)
	p.quotaMu.Lock()
	defer p.quotaMu.Unlock()
	p.pruneTelemetryQuotaBuckets(windowStart)

	if tenantLimit > 0 && quotaBucketCount(p.tenantQuotaBuckets, tenantID, windowStart) >= tenantLimit {
		return false
	}
	if appLimit > 0 && quotaBucketCount(p.appQuotaBuckets, appID, windowStart) >= appLimit {
		return false
	}
	if tenantLimit > 0 {
		incrementQuotaBucket(p.tenantQuotaBuckets, tenantID, windowStart)
	}
	if appLimit > 0 {
		incrementQuotaBucket(p.appQuotaBuckets, appID, windowStart)
	}
	return true
}

func (p *Pipeline) pruneTelemetryQuotaBuckets(windowStart time.Time) {
	if len(p.tenantQuotaBuckets)+len(p.appQuotaBuckets) < 2048 {
		return
	}
	cutoff := windowStart.Add(-2 * time.Minute)
	for key, bucket := range p.tenantQuotaBuckets {
		if bucket.WindowStart.Before(cutoff) {
			delete(p.tenantQuotaBuckets, key)
		}
	}
	for key, bucket := range p.appQuotaBuckets {
		if bucket.WindowStart.Before(cutoff) {
			delete(p.appQuotaBuckets, key)
		}
	}
}

func quotaBucketCount(buckets map[string]telemetryQuotaBucket, key string, windowStart time.Time) int {
	bucket := buckets[key]
	if !bucket.WindowStart.Equal(windowStart) {
		return 0
	}
	return bucket.Count
}

func incrementQuotaBucket(buckets map[string]telemetryQuotaBucket, key string, windowStart time.Time) {
	bucket := buckets[key]
	if !bucket.WindowStart.Equal(windowStart) {
		bucket = telemetryQuotaBucket{WindowStart: windowStart}
	}
	bucket.Count++
	buckets[key] = bucket
}

func (p *Pipeline) recordTenantMeter(event Event, outcome string) {
	tenantID := strings.TrimSpace(event.Attributes["tenant_id"])
	if tenantID == "" {
		return
	}
	p.meterMu.Lock()
	defer p.meterMu.Unlock()
	if _, ok := p.tenantMeters[tenantID]; !ok && len(p.tenantMeters) >= 4096 {
		return
	}
	meter := p.tenantMeters[tenantID]
	switch outcome {
	case "received":
		meter.Received++
	case "dropped":
		meter.Dropped++
	case "quota_dropped":
		meter.QuotaDropped++
	}
	p.tenantMeters[tenantID] = meter
}

func (p *Pipeline) tenantMeterSnapshot() []telemetryTenantMeterSnapshot {
	p.meterMu.Lock()
	defer p.meterMu.Unlock()
	items := make([]telemetryTenantMeterSnapshot, 0, len(p.tenantMeters))
	for tenantID, meter := range p.tenantMeters {
		items = append(items, telemetryTenantMeterSnapshot{
			TenantID:     tenantID,
			Received:     meter.Received,
			Dropped:      meter.Dropped,
			QuotaDropped: meter.QuotaDropped,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].TenantID < items[j].TenantID
	})
	return items
}

func (p *Pipeline) recordError(err error) {
	if err == nil {
		return
	}
	p.lastError.Store(err.Error())
	p.logger.Printf("telemetry pipeline warning: %v", err)
}

func (p *Pipeline) lastErrorString() string {
	value := p.lastError.Load()
	if value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}

func otlpPathKind(path string) EventKind {
	switch path {
	case "/v1/logs":
		return EventKindLog
	case "/v1/metrics":
		return EventKindMetric
	case "/v1/traces":
		return EventKindSpan
	default:
		return ""
	}
}

func countPrometheusSamples(body []byte) int {
	count := 0
	scanner := bufio.NewScanner(bytes.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		count++
	}
	return count
}

func writePipelineJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
