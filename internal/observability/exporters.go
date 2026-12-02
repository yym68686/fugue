package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"

	"github.com/golang/snappy"
)

const defaultClickHouseDatabase = "fugue_observability"

// Successful exporters acknowledge the HTTP status, not an application body.
// Consume small responses (including empty chunked framing) before Close so
// HTTP/1 connections can be reused. This is best-effort, bounded to 4 KiB and
// the request's existing context/client timeout. A read failure must not turn
// an acknowledged write into a retry, which could duplicate persisted events.
func drainExporterSuccessResponse(body io.Reader) {
	_, _ = io.CopyN(io.Discard, body, 4096)
}

type MultiExporter struct {
	exporters    []Exporter
	observations *exportObservations
}

func NewConfiguredExporter(cfg Config, client *http.Client) Exporter {
	return newConfiguredObservedExporter(cfg, client, nil)
}

func newConfiguredObservedExporter(cfg Config, client *http.Client, observations *exportObservations) Exporter {
	cfg = cfg.Normalize()
	if client == nil {
		client = &http.Client{Timeout: cfg.ExportTimeout}
	}
	exporters := []Exporter{}
	if cfg.MetricsRemoteWriteURL != "" {
		exporters = append(exporters, &PrometheusRemoteWriteExporter{
			Client:         client,
			RemoteWriteURL: cfg.MetricsRemoteWriteURL,
			observations:   observations,
		})
	}
	if cfg.LokiURL != "" {
		exporters = append(exporters, LokiExporter{
			Client:       client,
			PushURL:      normalizeLokiPushURL(cfg.LokiURL),
			observations: observations,
		})
	}
	if cfg.ClickHouseDSN != "" {
		exporter := NewClickHouseExporter(cfg.ClickHouseDSN, client)
		exporter.observations = observations
		exporters = append(exporters, exporter)
	}
	switch len(exporters) {
	case 0:
		return NoopExporter{}
	case 1:
		return exporters[0]
	default:
		return MultiExporter{exporters: exporters}
	}
}

func (e MultiExporter) Name() string {
	names := make([]string, 0, len(e.exporters))
	for _, exporter := range e.exporters {
		names = append(names, exporter.Name())
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

func (e MultiExporter) Export(ctx context.Context, events []Event) error {
	var errs []error
	for _, exporter := range e.exporters {
		if err := e.observations.export(ctx, exporter, events, 1); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", exporter.Name(), err))
		}
	}
	return errors.Join(errs...)
}

func (e MultiExporter) ExportWithRetry(ctx context.Context, events []Event, attempts int) error {
	return e.ExportWithRetryTimeout(ctx, events, attempts, 0)
}

func (e MultiExporter) ExportWithRetryTimeout(ctx context.Context, events []Event, attempts int, timeout time.Duration) error {
	if attempts < 1 {
		attempts = 1
	}
	remaining := append([]Exporter(nil), e.exporters...)
	var errs []error
	for attempt := 1; attempt <= attempts; attempt++ {
		errs = nil
		failed := remaining[:0]
		for _, exporter := range remaining {
			attemptCtx, cancel := exportAttemptContext(ctx, timeout)
			err := e.observations.export(attemptCtx, exporter, events, attempt)
			cancel()
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", exporter.Name(), err))
				failed = append(failed, exporter)
			}
		}
		if len(failed) == 0 {
			return nil
		}
		remaining = append([]Exporter(nil), failed...)
		if attempt < attempts {
			select {
			case <-ctx.Done():
				return errors.Join(errs...)
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
	}
	return errors.Join(errs...)
}

func exportAttemptContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

type PrometheusRemoteWriteExporter struct {
	Client         *http.Client
	RemoteWriteURL string
	observations   *exportObservations
	mu             sync.Mutex
	lastTimestamp  map[string]int64
}

type prometheusTimeSeries struct {
	Labels    map[string]string
	Value     float64
	Timestamp int64
}

func (e *PrometheusRemoteWriteExporter) Name() string {
	return "metrics"
}

func (e *PrometheusRemoteWriteExporter) Export(ctx context.Context, events []Event) error {
	if e == nil {
		return nil
	}
	if strings.TrimSpace(e.RemoteWriteURL) == "" {
		return nil
	}
	series := make([]prometheusTimeSeries, 0, len(events))
	for _, event := range events {
		if event.Kind != EventKindMetric {
			continue
		}
		item, ok := prometheusTimeSeriesForEvent(event)
		if ok {
			series = append(series, item)
		}
	}
	var commit func()
	series, commit = e.filterPrometheusTimeSeries(series)
	if len(series) == 0 {
		return nil
	}
	body := snappy.Encode(nil, encodePrometheusWriteRequest(series))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSpace(e.RemoteWriteURL), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create Prometheus remote write request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := observedExportHTTP(e.Client, req, e.observations, exportHTTPMetrics)
	if err != nil {
		return fmt.Errorf("push Prometheus remote write payload: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("push Prometheus remote write payload returned %s: %s", resp.Status, strings.TrimSpace(string(responseBody)))
	}
	drainExporterSuccessResponse(resp.Body)
	commit()
	return nil
}

func (e *PrometheusRemoteWriteExporter) filterPrometheusTimeSeries(series []prometheusTimeSeries) ([]prometheusTimeSeries, func()) {
	if len(series) == 0 {
		return nil, func() {}
	}
	sort.SliceStable(series, func(i, j int) bool {
		leftKey := stableLabelKey(series[i].Labels)
		rightKey := stableLabelKey(series[j].Labels)
		if leftKey != rightKey {
			return leftKey < rightKey
		}
		return series[i].Timestamp < series[j].Timestamp
	})

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.lastTimestamp == nil {
		e.lastTimestamp = map[string]int64{}
	}

	filtered := make([]prometheusTimeSeries, 0, len(series))
	pendingMax := map[string]int64{}
	for _, item := range series {
		key := stableLabelKey(item.Labels)
		last := e.lastTimestamp[key]
		if pending := pendingMax[key]; pending > last {
			last = pending
		}
		if item.Timestamp <= last {
			continue
		}
		pendingMax[key] = item.Timestamp
		filtered = append(filtered, item)
	}

	commit := func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.lastTimestamp == nil {
			e.lastTimestamp = map[string]int64{}
		}
		for key, timestamp := range pendingMax {
			if timestamp > e.lastTimestamp[key] {
				e.lastTimestamp[key] = timestamp
			}
		}
	}
	return filtered, commit
}

func prometheusTimeSeriesForEvent(event Event) (prometheusTimeSeries, bool) {
	metricName := firstNonEmpty(
		event.Attributes["__name__"],
		event.Attributes["metric"],
		event.Attributes["name"],
		"fugue_telemetry_metric_event",
	)
	labels := map[string]string{"__name__": sanitizePrometheusLabelValue(metricName)}
	for key, value := range event.Attributes {
		key = strings.TrimSpace(key)
		if key == "" || key == "__name__" || key == "metric" || key == "name" || key == "value" || key == "sample_count" {
			continue
		}
		if !IsAllowedMetricLabel(key) || IsDeniedMetricLabel(key) {
			continue
		}
		if clean := sanitizePrometheusLabelValue(value); clean != "" {
			labels[key] = clean
		}
	}
	value := 1.0
	if parsed, ok := parseFloatAttribute(event.Attributes, "value"); ok {
		value = parsed
	} else if parsed, ok := parseFloatAttribute(event.Attributes, "sample_count"); ok {
		value = parsed
	}
	timestamp := event.Timestamp
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	return prometheusTimeSeries{
		Labels:    labels,
		Value:     value,
		Timestamp: timestamp.UTC().UnixMilli(),
	}, true
}

func parseFloatAttribute(attrs map[string]string, key string) (float64, bool) {
	raw := strings.TrimSpace(attrs[key])
	if raw == "" {
		return 0, false
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, false
	}
	return value, true
}

func sanitizePrometheusLabelValue(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 256 {
		return value[:256]
	}
	return value
}

func encodePrometheusWriteRequest(series []prometheusTimeSeries) []byte {
	var out []byte
	for _, item := range series {
		var ts []byte
		labels := make([]string, 0, len(item.Labels))
		for key := range item.Labels {
			labels = append(labels, key)
		}
		sort.Strings(labels)
		for _, key := range labels {
			label := encodeProtoStringField(1, key)
			label = append(label, encodeProtoStringField(2, item.Labels[key])...)
			ts = append(ts, encodeProtoBytesField(1, label)...)
		}
		var sample []byte
		sample = append(sample, encodeProtoFixed64Field(1, math.Float64bits(item.Value))...)
		sample = append(sample, encodeProtoVarintField(2, uint64(item.Timestamp))...)
		ts = append(ts, encodeProtoBytesField(2, sample)...)
		out = append(out, encodeProtoBytesField(1, ts)...)
	}
	return out
}

func encodeProtoStringField(fieldNumber int, value string) []byte {
	return encodeProtoBytesField(fieldNumber, []byte(value))
}

func encodeProtoBytesField(fieldNumber int, value []byte) []byte {
	out := encodeProtoTag(fieldNumber, 2)
	out = append(out, encodeProtoVarint(uint64(len(value)))...)
	out = append(out, value...)
	return out
}

func encodeProtoFixed64Field(fieldNumber int, value uint64) []byte {
	out := encodeProtoTag(fieldNumber, 1)
	for i := 0; i < 8; i++ {
		out = append(out, byte(value>>(8*i)))
	}
	return out
}

func encodeProtoVarintField(fieldNumber int, value uint64) []byte {
	out := encodeProtoTag(fieldNumber, 0)
	out = append(out, encodeProtoVarint(value)...)
	return out
}

func encodeProtoTag(fieldNumber int, wireType int) []byte {
	return encodeProtoVarint(uint64(fieldNumber<<3 | wireType))
}

func encodeProtoVarint(value uint64) []byte {
	out := []byte{}
	for value >= 0x80 {
		out = append(out, byte(value)|0x80)
		value >>= 7
	}
	out = append(out, byte(value))
	return out
}

type LokiExporter struct {
	Client       *http.Client
	PushURL      string
	observations *exportObservations
}

type lokiPushRequest struct {
	Streams []lokiStream `json:"streams"`
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

func (e LokiExporter) Name() string {
	return "logs"
}

func (e LokiExporter) Export(ctx context.Context, events []Event) error {
	if strings.TrimSpace(e.PushURL) == "" {
		return nil
	}
	streamsByKey := map[string]*lokiStream{}
	for _, event := range events {
		if event.Kind != EventKindLog {
			continue
		}
		labels := lokiLabels(event)
		key := stableLabelKey(labels)
		stream := streamsByKey[key]
		if stream == nil {
			stream = &lokiStream{Stream: labels}
			streamsByKey[key] = stream
		}
		lines, err := lokiLogLines(event)
		if err != nil {
			return fmt.Errorf("marshal Loki log line: %w", err)
		}
		for _, line := range lines {
			stream.Values = append(stream.Values, [2]string{
				strconv.FormatInt(event.Timestamp.UTC().UnixNano(), 10),
				line,
			})
		}
	}
	if len(streamsByKey) == 0 {
		return nil
	}
	payload := lokiPushRequest{Streams: make([]lokiStream, 0, len(streamsByKey))}
	for _, stream := range streamsByKey {
		payload.Streams = append(payload.Streams, *stream)
	}
	sort.Slice(payload.Streams, func(i, j int) bool {
		return stableLabelKey(payload.Streams[i].Stream) < stableLabelKey(payload.Streams[j].Stream)
	})
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal Loki payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.PushURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create Loki request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := observedExportHTTP(e.Client, req, e.observations, exportHTTPLogs)
	if err != nil {
		return fmt.Errorf("push Loki payload: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("push Loki payload returned %s: %s", resp.Status, strings.TrimSpace(string(responseBody)))
	}
	drainExporterSuccessResponse(resp.Body)
	return nil
}

type lokiLine struct {
	Timestamp  string            `json:"timestamp"`
	Kind       EventKind         `json:"kind"`
	Source     string            `json:"source,omitempty"`
	Message    string            `json:"message,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

func lokiLogLine(event Event) lokiLine {
	return lokiLine{
		Timestamp:  event.Timestamp.UTC().Format(time.RFC3339Nano),
		Kind:       event.Kind,
		Source:     event.Source,
		Message:    event.Message,
		Attributes: event.Attributes,
	}
}

func lokiLabels(event Event) map[string]string {
	labels := map[string]string{}
	for _, key := range []string{"tenant_id", "project_id", "app_id", "runtime_id", "namespace", "pod", "container", "component", "level"} {
		if value := strings.TrimSpace(event.Attributes[key]); value != "" {
			labels[key] = sanitizeLokiLabelValue(value)
		}
	}
	if labels["component"] == "" {
		labels["component"] = "telemetry"
	}
	return labels
}

func sanitizeLokiLabelValue(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 128 {
		return value[:128]
	}
	return value
}

func stableLabelKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key+"="+labels[key])
	}
	return strings.Join(parts, "\xff")
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func normalizeLokiPushURL(raw string) string {
	raw = strings.TrimSpace(raw)
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	cleanPath := strings.TrimRight(parsed.Path, "/")
	if !strings.HasSuffix(cleanPath, "/loki/api/v1/push") {
		cleanPath = path.Join(cleanPath, "/loki/api/v1/push")
	}
	parsed.Path = cleanPath
	return parsed.String()
}

type ClickHouseExporter struct {
	Client       *http.Client
	Target       clickHouseTarget
	parseErr     error
	observations *exportObservations
}

type clickHouseTarget struct {
	URL      *url.URL
	Database string
	Username string
	Password string
}

func NewClickHouseExporter(rawDSN string, client *http.Client) ClickHouseExporter {
	target, err := parseClickHouseTarget(rawDSN)
	return ClickHouseExporter{
		Client:   client,
		Target:   target,
		parseErr: err,
	}
}

func (e ClickHouseExporter) Name() string {
	return "analytics"
}

func (e ClickHouseExporter) Export(ctx context.Context, events []Event) error {
	if e.parseErr != nil {
		return e.parseErr
	}
	rowsByTable := map[string][][]byte{}
	for _, event := range events {
		table, row, err := clickHouseRowForEvent(event)
		if err != nil {
			return err
		}
		if table == "" {
			continue
		}
		raw, err := json.Marshal(row)
		if err != nil {
			return fmt.Errorf("marshal ClickHouse row for %s: %w", table, err)
		}
		rowsByTable[table] = append(rowsByTable[table], raw)
	}
	if len(rowsByTable) == 0 {
		return nil
	}
	var errs []error
	for table, rows := range rowsByTable {
		if err := e.insertRows(ctx, table, rows); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e ClickHouseExporter) insertRows(ctx context.Context, table string, rows [][]byte) error {
	if len(rows) == 0 {
		return nil
	}
	body := bytes.Join(rows, []byte("\n"))
	body = append(body, '\n')

	endpoint := *e.Target.URL
	query := endpoint.Query()
	if e.Target.Database != "" {
		query.Set("database", e.Target.Database)
	}
	query.Set("query", "INSERT INTO "+clickHouseQualifiedTable(e.Target.Database, table)+" FORMAT JSONEachRow")
	endpoint.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create ClickHouse request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if e.Target.Username != "" {
		req.SetBasicAuth(e.Target.Username, e.Target.Password)
	}
	resp, err := observedExportHTTP(e.Client, req, e.observations, exportHTTPTableIndex(table))
	if err != nil {
		return fmt.Errorf("insert ClickHouse rows into %s: %w", table, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("insert ClickHouse rows into %s returned %s: %s", table, resp.Status, strings.TrimSpace(string(responseBody)))
	}
	drainExporterSuccessResponse(resp.Body)
	return nil
}

func (e ClickHouseExporter) QueryJSONEachRow(ctx context.Context, queryText string, maxPayloadBytes int64) ([]map[string]any, error) {
	return e.queryJSONEachRow(ctx, queryText, maxPayloadBytes, false)
}

// QueryCompleteJSONEachRow fails on a server-side result limit rather than
// accepting a valid-looking prefix. Use it when rows are durable evidence.
func (e ClickHouseExporter) QueryCompleteJSONEachRow(ctx context.Context, queryText string, maxPayloadBytes int64) ([]map[string]any, error) {
	return e.queryJSONEachRow(ctx, queryText, maxPayloadBytes, true)
}

func (e ClickHouseExporter) queryJSONEachRow(ctx context.Context, queryText string, maxPayloadBytes int64, complete bool) ([]map[string]any, error) {
	if e.parseErr != nil {
		return nil, e.parseErr
	}
	queryText = strings.TrimSpace(queryText)
	if queryText == "" {
		return nil, errors.New("empty ClickHouse query")
	}
	if maxPayloadBytes <= 0 {
		maxPayloadBytes = DefaultMaxPayloadBytes
	}

	endpoint := *e.Target.URL
	query := endpoint.Query()
	if e.Target.Database != "" {
		query.Set("database", e.Target.Database)
	}
	query.Set("query", queryText)
	query.Set("max_execution_time", "5")
	query.Set("max_result_bytes", strconv.FormatInt(maxPayloadBytes, 10))
	query.Set("result_overflow_mode", "break")
	if complete {
		query.Set("result_overflow_mode", "throw")
		query.Set("wait_end_of_query", "1")
	}
	endpoint.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("create ClickHouse query request: %w", err)
	}
	if e.Target.Username != "" {
		req.SetBasicAuth(e.Target.Username, e.Target.Password)
	}
	resp, err := e.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query ClickHouse: %w", err)
	}
	defer resp.Body.Close()
	readLimit := maxPayloadBytes
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, readLimit))
	if err != nil {
		return nil, fmt.Errorf("read ClickHouse query response: %w", err)
	}
	if complete && strings.TrimSpace(resp.Header.Get("X-ClickHouse-Exception-Code")) != "" {
		return nil, fmt.Errorf("ClickHouse evidence query returned an exception (%s)", resp.Status)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("query ClickHouse returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	if int64(len(body)) > maxPayloadBytes {
		return nil, fmt.Errorf("ClickHouse JSONEachRow response exceeded max payload bytes (%d)", maxPayloadBytes)
	}
	rows := []map[string]any{}
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		row := map[string]any{}
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, fmt.Errorf("decode ClickHouse JSONEachRow response: %w", err)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func clickHouseQualifiedTable(database string, table string) string {
	database = sanitizeClickHouseIdentifier(database)
	if database == "" {
		database = defaultClickHouseDatabase
	}
	return database + "." + sanitizeClickHouseIdentifier(table)
}

func parseClickHouseTarget(raw string) (clickHouseTarget, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return clickHouseTarget{}, errors.New("empty ClickHouse DSN")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return clickHouseTarget{}, errors.New("invalid ClickHouse DSN")
	}
	target := clickHouseTarget{Database: defaultClickHouseDatabase}
	if parsed.User != nil {
		target.Username = parsed.User.Username()
		target.Password, _ = parsed.User.Password()
		parsed.User = nil
	}
	switch parsed.Scheme {
	case "http", "https":
		if database := strings.Trim(parsed.Query().Get("database"), " /"); database != "" {
			target.Database = database
		}
		target.URL = parsed
	case "clickhouse":
		database := strings.Trim(parsed.EscapedPath(), " /")
		if database != "" {
			target.Database = database
		}
		scheme := "http"
		if parsed.Query().Get("secure") == "true" || parsed.Query().Get("protocol") == "https" {
			scheme = "https"
		}
		host := parsed.Host
		if parsed.Port() == "" {
			host = net.JoinHostPort(parsed.Hostname(), "8123")
		}
		target.URL = &url.URL{Scheme: scheme, Host: host}
	default:
		return clickHouseTarget{}, errors.New("ClickHouse DSN must use http, https, or clickhouse scheme")
	}
	return target, nil
}

func clickHouseRowForEvent(event Event) (string, any, error) {
	switch clickHouseTableForEvent(event) {
	case "request_facts":
		if !requestFactEventComplete(event) {
			return "app_events", clickHouseIncompleteRequestFactAppEventRow(event), nil
		}
		return "request_facts", clickHouseRequestFactRow(event), nil
	case "request_spans":
		return "request_spans", clickHouseRequestSpanRow(event), nil
	case "app_events":
		return "app_events", clickHouseAppEventRow(event), nil
	case "edge_route_decisions":
		if !edgeRouteDecisionEventComplete(event) {
			return "app_events", clickHouseIncompleteEdgeRouteDecisionAppEventRow(event), nil
		}
		return "edge_route_decisions", clickHouseEdgeRouteDecisionRow(event), nil
	case "edge_route_decision_missing_links":
		return "edge_route_decision_missing_links", clickHouseEdgeRouteDecisionMissingLinkRow(event), nil
	case "":
		return "", nil, nil
	default:
		return "", nil, errors.New("unsupported ClickHouse observability table")
	}
}

func clickHouseTableForEvent(event Event) string {
	for _, key := range []string{"fugue_table", "table"} {
		switch strings.ToLower(strings.TrimSpace(event.Attributes[key])) {
		case "request_facts", "request_fact":
			return "request_facts"
		case "request_spans", "request_span":
			return "request_spans"
		case "app_events", "app_event":
			return "app_events"
		case "edge_route_decisions", "edge_route_decision":
			return "edge_route_decisions"
		case "edge_route_decision_missing_links", "edge_route_decision_missing_link":
			return "edge_route_decision_missing_links"
		}
	}
	switch event.Kind {
	case EventKindSpan:
		return "request_spans"
	default:
		switch strings.ToLower(strings.TrimSpace(event.Attributes["event_type"])) {
		case "request_fact", "request_summary":
			return "request_facts"
		case "request_span", "trace_span":
			return "request_spans"
		case "app_event", "operation_event", "deploy_event", "runtime_event", "platform_event", "edge_event", "request_fact_incomplete", "edge_request_body_buffer_progress", "edge_request_body_buffer_slow", "edge_front_tcp_connection":
			return "app_events"
		case "edge_route_decision":
			return "edge_route_decisions"
		case "edge_route_decision_material_missing":
			return "edge_route_decision_missing_links"
		default:
			return ""
		}
	}
}

type requestFactRow struct {
	Timestamp          string `json:"ts"`
	TenantID           string `json:"tenant_id"`
	ProjectID          string `json:"project_id"`
	AppID              string `json:"app_id"`
	RuntimeID          string `json:"runtime_id"`
	EdgeID             string `json:"edge_id"`
	Pod                string `json:"pod"`
	TraceID            string `json:"trace_id"`
	RequestID          string `json:"request_id"`
	RouteID            string `json:"route_id"`
	DecisionID         string `json:"decision_id"`
	BundleVersion      string `json:"bundle_version"`
	RouteGeneration    string `json:"route_generation"`
	CorrelationKey     string `json:"correlation_key"`
	StatusReason       string `json:"status_reason"`
	PlatformErrorClass string `json:"platform_error_class"`
	OriginConnected    bool   `json:"origin_connected"`
	EdgeGroupID        string `json:"edge_group_id"`
	Slot               string `json:"slot"`
	ReleaseEpoch       string `json:"release_epoch"`
	Hostname           string `json:"hostname"`
	PathTemplate       string `json:"path_template"`
	Method             string `json:"method"`
	StatusCode         uint16 `json:"status_code"`
	StatusClass        string `json:"status_class"`
	DurationMS         uint32 `json:"duration_ms"`
	TTFBMS             uint32 `json:"ttfb_ms"`
	UpstreamMS         uint32 `json:"upstream_ms"`
	BytesIn            uint64 `json:"bytes_in"`
	BytesOut           uint64 `json:"bytes_out"`
	Streaming          bool   `json:"streaming"`
	ErrorType          string `json:"error_type"`
	DeploymentID       string `json:"deployment_id"`
	OperationID        string `json:"operation_id"`
	SummaryJSON        string `json:"summary_json"`
}

type edgeRouteDecisionRow struct {
	Timestamp          string `json:"ts"`
	IngestedAtNanos    uint64 `json:"ingested_at_unix_nano"`
	TenantID           string `json:"tenant_id"`
	ProjectID          string `json:"project_id"`
	AppID              string `json:"app_id"`
	Hostname           string `json:"hostname"`
	PathPrefix         string `json:"path_prefix"`
	EdgeGroupID        string `json:"edge_group_id"`
	DecisionID         string `json:"decision_id"`
	BundleVersion      string `json:"bundle_version"`
	RouteGeneration    string `json:"route_generation"`
	CorrelationKey     string `json:"correlation_key"`
	FinalStatus        string `json:"final_status"`
	PlatformErrorClass string `json:"platform_error_class"`
	FinalReason        string `json:"final_reason"`
	InvariantJSON      string `json:"invariant_violations_json"`
	MaterialJSON       string `json:"material_json"`
}

type edgeRouteDecisionMissingLinkRow struct {
	Timestamp       string `json:"ts"`
	IngestedAtNanos uint64 `json:"ingested_at_unix_nano"`
	TenantID        string `json:"tenant_id"`
	AppID           string `json:"app_id"`
	Hostname        string `json:"hostname"`
	RequestID       string `json:"request_id"`
	EdgeID          string `json:"edge_id"`
	DecisionID      string `json:"decision_id"`
	BundleVersion   string `json:"bundle_version"`
	RouteGeneration string `json:"route_generation"`
	CorrelationKey  string `json:"correlation_key"`
	Reason          string `json:"reason"`
	MaterialJSON    string `json:"material_json"`
}

type requestSpanRow struct {
	Timestamp      string `json:"ts"`
	TenantID       string `json:"tenant_id"`
	ProjectID      string `json:"project_id"`
	AppID          string `json:"app_id"`
	RuntimeID      string `json:"runtime_id"`
	Service        string `json:"service"`
	TraceID        string `json:"trace_id"`
	SpanID         string `json:"span_id"`
	ParentSpanID   string `json:"parent_span_id"`
	RequestID      string `json:"request_id"`
	Stage          string `json:"stage"`
	StageMS        uint32 `json:"stage_ms"`
	StatusCode     uint16 `json:"status_code"`
	ErrorType      string `json:"error_type"`
	AttributesJSON string `json:"attributes_json"`
}

type appEventRow struct {
	Timestamp      string `json:"ts"`
	TenantID       string `json:"tenant_id"`
	ProjectID      string `json:"project_id"`
	AppID          string `json:"app_id"`
	EventType      string `json:"event_type"`
	Severity       string `json:"severity"`
	OperationID    string `json:"operation_id"`
	DeploymentID   string `json:"deployment_id"`
	RuntimeID      string `json:"runtime_id"`
	Pod            string `json:"pod"`
	Message        string `json:"message"`
	AttributesJSON string `json:"attributes_json"`
}

var requestSummaryDimensionKeys = map[string]struct{}{
	"channel":        {},
	"cooldown_count": {},
	"error_type":     {},
	"method":         {},
	"model":          {},
	"provider":       {},
	"request_kind":   {},
	"retry_count":    {},
	"role":           {},
	"route":          {},
	"status_class":   {},
	"stream":         {},
	"streaming":      {},
}

func clickHouseRequestFactRow(event Event) requestFactRow {
	return requestFactRow{
		Timestamp:          clickHouseTime(event.Timestamp),
		TenantID:           eventAttr(event, "tenant_id"),
		ProjectID:          eventAttr(event, "project_id"),
		AppID:              eventAttr(event, "app_id"),
		RuntimeID:          eventAttr(event, "runtime_id"),
		EdgeID:             eventAttr(event, "edge_id"),
		Pod:                eventAttr(event, "pod"),
		TraceID:            eventAttr(event, "trace_id"),
		RequestID:          eventAttr(event, "request_id"),
		RouteID:            eventAttr(event, "route_id"),
		DecisionID:         eventAttr(event, "decision_id"),
		BundleVersion:      eventAttr(event, "bundle_version"),
		RouteGeneration:    firstAttr(event, "route_generation", "route_id"),
		CorrelationKey:     eventAttr(event, "correlation_key"),
		StatusReason:       eventAttr(event, "status_reason"),
		PlatformErrorClass: eventAttr(event, "platform_error_class"),
		OriginConnected:    boolAttr(event, "origin_connected"),
		EdgeGroupID:        eventAttr(event, "edge_group_id"),
		Slot:               eventAttr(event, "slot"),
		ReleaseEpoch:       eventAttr(event, "release_epoch"),
		Hostname:           eventAttr(event, "hostname"),
		PathTemplate:       firstAttr(event, "path_template", "path", "route"),
		Method:             eventAttr(event, "method"),
		StatusCode:         uint16Attr(event, "status_code"),
		StatusClass:        firstAttr(event, "status_class", "status"),
		DurationMS:         uint32Attr(event, "duration_ms", "total_ms"),
		TTFBMS:             uint32Attr(event, "ttfb_ms"),
		UpstreamMS:         uint32Attr(event, "upstream_ms"),
		BytesIn:            uint64Attr(event, "bytes_in"),
		BytesOut:           uint64Attr(event, "bytes_out"),
		Streaming:          boolAttr(event, "streaming", "stream"),
		ErrorType:          eventAttr(event, "error_type"),
		DeploymentID:       eventAttr(event, "deployment_id"),
		OperationID:        eventAttr(event, "operation_id"),
		SummaryJSON:        summaryJSON(event),
	}
}

func clickHouseEdgeRouteDecisionRow(event Event) edgeRouteDecisionRow {
	timestamp := event.Timestamp.UTC()
	return edgeRouteDecisionRow{
		Timestamp:          clickHouseTime(timestamp),
		IngestedAtNanos:    uint64(timestamp.UnixNano()),
		TenantID:           eventAttr(event, "tenant_id"),
		ProjectID:          eventAttr(event, "project_id"),
		AppID:              eventAttr(event, "app_id"),
		Hostname:           eventAttr(event, "hostname"),
		PathPrefix:         eventAttr(event, "path_prefix"),
		EdgeGroupID:        eventAttr(event, "edge_group_id"),
		DecisionID:         eventAttr(event, "decision_id"),
		BundleVersion:      eventAttr(event, "bundle_version"),
		RouteGeneration:    eventAttr(event, "route_generation"),
		CorrelationKey:     eventAttr(event, "correlation_key"),
		FinalStatus:        eventAttr(event, "final_status"),
		PlatformErrorClass: eventAttr(event, "platform_error_class"),
		FinalReason:        eventAttr(event, "final_reason"),
		InvariantJSON:      firstAttr(event, "invariant_violations_json", "invariant_violations"),
		MaterialJSON:       attributesJSON(event),
	}
}

func edgeRouteDecisionEventComplete(event Event) bool {
	return eventAttr(event, "app_id") != "" &&
		eventAttr(event, "decision_id") != "" &&
		eventAttr(event, "bundle_version") != "" &&
		eventAttr(event, "route_generation") != "" &&
		eventAttr(event, "correlation_key") != ""
}

func clickHouseIncompleteEdgeRouteDecisionAppEventRow(event Event) appEventRow {
	attrs := cloneEventAttributes(event.Attributes)
	attrs["event_type"] = "edge_route_decision_incomplete"
	attrs["severity"] = "warning"
	attrs["original_event_type"] = "edge_route_decision"
	attrs["fugue_table"] = "app_events"
	incomplete := event
	incomplete.Message = "incomplete edge route decision rejected"
	incomplete.Attributes = attrs
	return clickHouseAppEventRow(incomplete)
}

func clickHouseEdgeRouteDecisionMissingLinkRow(event Event) edgeRouteDecisionMissingLinkRow {
	timestamp := event.Timestamp.UTC()
	return edgeRouteDecisionMissingLinkRow{
		Timestamp:       clickHouseTime(timestamp),
		IngestedAtNanos: uint64(timestamp.UnixNano()),
		TenantID:        eventAttr(event, "tenant_id"),
		AppID:           eventAttr(event, "app_id"),
		Hostname:        eventAttr(event, "hostname"),
		RequestID:       eventAttr(event, "request_id"),
		EdgeID:          eventAttr(event, "edge_id"),
		DecisionID:      eventAttr(event, "decision_id"),
		BundleVersion:   eventAttr(event, "bundle_version"),
		RouteGeneration: eventAttr(event, "route_generation"),
		CorrelationKey:  eventAttr(event, "correlation_key"),
		Reason:          firstAttr(event, "reason", "status_reason"),
		MaterialJSON:    attributesJSON(event),
	}
}

func cloneEventAttributes(values map[string]string) map[string]string {
	out := make(map[string]string, len(values)+4)
	for key, value := range values {
		out[key] = value
	}
	return out
}

func requestFactEventComplete(event Event) bool {
	return len(missingRequestFactFields(event)) == 0
}

// Platform routes have no tenant app. Keep their explicit route identity rather
// than inventing an app ID or discarding API/mesh errors from request_facts.
func requestFactHasOwner(event Event) bool {
	if eventAttr(event, "app_id") != "" {
		return true
	}
	kind := eventAttr(event, "route_kind")
	if kind == "" {
		kind = summaryString(legacyRequestFactSummary(eventAttr(event, "summary_json")), "route_kind")
	}
	// Platform configuration gives infrastructure routes descriptive subtypes
	// (API, mesh, gateway, ...). Honor that namespace without requiring a code
	// release for each subtype; tenant route kinds remain outside this scope.
	platformOwned := kind == model.EdgeRouteKindPlatformRoute ||
		(strings.HasPrefix(kind, "control-plane-") && len(kind) > len("control-plane-"))
	return platformOwned && eventAttr(event, "tenant_id") == "" &&
		eventAttr(event, "project_id") == "" && eventAttr(event, "hostname") != "" &&
		eventAttr(event, "edge_id") != "" && eventAttr(event, "route_id") != ""
}

func clickHouseIncompleteRequestFactAppEventRow(event Event) appEventRow {
	attrs := map[string]string{}
	for key, value := range event.Attributes {
		attrs[key] = value
	}
	attrs["event_type"] = "request_fact_incomplete"
	attrs["severity"] = "warning"
	attrs["original_event_type"] = firstAttr(event, "event_type", "kind")
	attrs["missing_fields"] = strings.Join(missingRequestFactFields(event), ",")
	attrs["fugue_table"] = "app_events"
	incomplete := event
	incomplete.Message = "incomplete request fact rejected"
	incomplete.Attributes = attrs
	return clickHouseAppEventRow(incomplete)
}

func missingRequestFactFields(event Event) []string {
	missing := []string{}
	if !requestFactHasOwner(event) {
		missing = append(missing, "app_id")
	}
	if firstAttr(event, "request_id", "trace_id") == "" {
		missing = append(missing, "request_id_or_trace_id")
	}
	if firstAttr(event, "path_template", "path", "route") == "" {
		missing = append(missing, "path")
	}
	if uint16Attr(event, "status_code") == 0 {
		missing = append(missing, "status_code")
	}
	return missing
}

func clickHouseRequestSpanRow(event Event) requestSpanRow {
	return requestSpanRow{
		Timestamp:      clickHouseTime(event.Timestamp),
		TenantID:       eventAttr(event, "tenant_id"),
		ProjectID:      eventAttr(event, "project_id"),
		AppID:          eventAttr(event, "app_id"),
		RuntimeID:      eventAttr(event, "runtime_id"),
		Service:        firstAttr(event, "service", "component"),
		TraceID:        eventAttr(event, "trace_id"),
		SpanID:         eventAttr(event, "span_id"),
		ParentSpanID:   eventAttr(event, "parent_span_id"),
		RequestID:      eventAttr(event, "request_id"),
		Stage:          firstAttr(event, "stage", "name"),
		StageMS:        uint32Attr(event, "stage_ms", "duration_ms"),
		StatusCode:     uint16Attr(event, "status_code"),
		ErrorType:      eventAttr(event, "error_type"),
		AttributesJSON: attributesJSON(event),
	}
}

func clickHouseAppEventRow(event Event) appEventRow {
	eventType := firstAttr(event, "event_type", "kind")
	if eventType == "" {
		eventType = string(event.Kind)
	}
	severity := firstAttr(event, "severity", "level")
	if severity == "" {
		severity = "info"
	}
	return appEventRow{
		Timestamp:      clickHouseTime(event.Timestamp),
		TenantID:       eventAttr(event, "tenant_id"),
		ProjectID:      eventAttr(event, "project_id"),
		AppID:          eventAttr(event, "app_id"),
		EventType:      eventType,
		Severity:       severity,
		OperationID:    eventAttr(event, "operation_id"),
		DeploymentID:   eventAttr(event, "deployment_id"),
		RuntimeID:      eventAttr(event, "runtime_id"),
		Pod:            eventAttr(event, "pod"),
		Message:        event.Message,
		AttributesJSON: appEventAttributesJSON(event),
	}
}

func eventAttr(event Event, key string) string {
	return strings.TrimSpace(event.Attributes[key])
}

func firstAttr(event Event, keys ...string) string {
	for _, key := range keys {
		if value := eventAttr(event, key); value != "" {
			return value
		}
	}
	return ""
}

func uint16Attr(event Event, keys ...string) uint16 {
	value := uint64Attr(event, keys...)
	if value > 65535 {
		return 65535
	}
	return uint16(value)
}

func uint32Attr(event Event, keys ...string) uint32 {
	value := uint64Attr(event, keys...)
	if value > 4294967295 {
		return 4294967295
	}
	return uint32(value)
}

func uint64Attr(event Event, keys ...string) uint64 {
	for _, key := range keys {
		raw := eventAttr(event, key)
		if raw == "" {
			continue
		}
		if value, err := strconv.ParseUint(raw, 10, 64); err == nil {
			return value
		}
		if value, err := strconv.ParseFloat(raw, 64); err == nil && value > 0 {
			return uint64(value)
		}
	}
	return 0
}

func boolAttr(event Event, keys ...string) bool {
	for _, key := range keys {
		raw := strings.ToLower(eventAttr(event, key))
		switch raw {
		case "true", "1", "yes":
			return true
		case "false", "0", "no":
			return false
		}
	}
	return false
}

func attributesJSON(event Event) string {
	if len(event.Attributes) == 0 {
		return "{}"
	}
	body, err := json.Marshal(event.Attributes)
	if err != nil {
		return "{}"
	}
	return string(body)
}

func appEventAttributesJSON(event Event) string {
	if raw := eventAttr(event, "attributes_json"); raw != "" && json.Valid([]byte(raw)) {
		return raw
	}
	return attributesJSON(event)
}

func summaryJSON(event Event) string {
	if raw := eventAttr(event, "summary_json"); raw != "" && json.Valid([]byte(raw)) {
		return raw
	}
	summary := map[string]string{}
	for key, value := range event.Attributes {
		if _, ok := requestSummaryDimensionKeys[key]; ok {
			summary[key] = value
			continue
		}
		if strings.HasPrefix(key, "summary.") {
			summary[strings.TrimPrefix(key, "summary.")] = value
		}
	}
	if len(summary) == 0 {
		return "{}"
	}
	body, err := json.Marshal(summary)
	if err != nil {
		return "{}"
	}
	return string(body)
}

func clickHouseTime(ts time.Time) string {
	if ts.IsZero() {
		ts = time.Now()
	}
	return ts.UTC().Format("2006-01-02 15:04:05.000")
}

func sanitizeClickHouseIdentifier(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		}
	}
	return b.String()
}
