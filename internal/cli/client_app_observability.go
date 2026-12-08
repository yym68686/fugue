package cli

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

type appObservabilitySourceStatus struct {
	Available       bool     `json:"available"`
	Status          string   `json:"status"`
	Mode            string   `json:"mode"`
	Retention       string   `json:"retention"`
	ActiveExporters []string `json:"active_exporters"`
	Reason          string   `json:"reason"`
	Freshness       string   `json:"freshness,omitempty"`
}

type appObservabilityWindow struct {
	Since string `json:"since"`
	Until string `json:"until"`
}

type appObservabilityDiagnosis struct {
	Bottleneck  string   `json:"bottleneck"`
	Confidence  float64  `json:"confidence"`
	Evidence    []string `json:"evidence"`
	NextActions []string `json:"next_actions"`
}

type appObservabilityWindowOptions struct {
	Since string `json:"since,omitempty"`
	Until string `json:"until,omitempty"`
}

type appObservabilityMetricsOptions struct {
	appObservabilityWindowOptions
	Query string
}

type appObservabilityLogsOptions struct {
	appObservabilityWindowOptions
	Limit   int
	TraceID string
	Grep    string
	Level   string
}

type appObservabilityRequestsOptions struct {
	appObservabilityWindowOptions
	Limit       int
	TraceID     string
	Path        string
	StatusClass string
	Slow        bool
	Errors      bool
	Follow      bool
	Fields      string
}

type appObservabilityDiagnosisOptions struct {
	appObservabilityWindowOptions
}

type appEdgeRouteDecisionOptions struct {
	appObservabilityWindowOptions
	Domain string
	Limit  int
}

type appRolloutTimelineOptions struct {
	Around string
	Window time.Duration
}

type appRolloutTimelineResponse struct {
	Source      appObservabilitySourceStatus `json:"source"`
	App         map[string]any               `json:"app"`
	Around      map[string]any               `json:"around"`
	Window      appObservabilityWindow       `json:"window"`
	Operations  []map[string]any             `json:"operations"`
	Events      []map[string]any             `json:"events"`
	Requests5xx []map[string]any             `json:"requests_5xx"`
	Kubernetes  map[string]any               `json:"kubernetes"`
	Warnings    []string                     `json:"warnings,omitempty"`
}

type appObservabilityMetricsSummaryResponse struct {
	Source  appObservabilitySourceStatus `json:"source"`
	Window  appObservabilityWindow       `json:"window"`
	Metrics []map[string]any             `json:"metrics"`
}

type appObservabilityMetricsTimeseriesResponse struct {
	Source appObservabilitySourceStatus `json:"source"`
	Window appObservabilityWindow       `json:"window"`
	Series []struct {
		Name            string `json:"name"`
		Unit            string `json:"unit"`
		Source          string `json:"source"`
		State           string `json:"state"`
		IntervalSeconds int    `json:"interval_seconds"`
		Points          []struct {
			ObservedAt string   `json:"observed_at"`
			Value      *float64 `json:"value"`
		} `json:"points"`
	} `json:"series"`
}

type appObservabilityMetricsQueryResponse struct {
	Source  appObservabilitySourceStatus `json:"source"`
	Window  appObservabilityWindow       `json:"window"`
	Query   string                       `json:"query"`
	Metrics []map[string]any             `json:"metrics"`
}

type appObservabilityLogsQueryResponse struct {
	Source appObservabilitySourceStatus `json:"source"`
	Window appObservabilityWindow       `json:"window"`
	Logs   []map[string]any             `json:"logs"`
}

type appObservabilityRequestsResponse struct {
	Source   appObservabilitySourceStatus `json:"source"`
	Window   appObservabilityWindow       `json:"window"`
	Requests []map[string]any             `json:"requests"`
}

type appObservabilityTraceResponse struct {
	Source  appObservabilitySourceStatus `json:"source"`
	TraceID string                       `json:"trace_id"`
	Spans   []map[string]any             `json:"spans"`
}

type appObservabilityDiagnosisResponse struct {
	Source    appObservabilitySourceStatus `json:"source"`
	Window    appObservabilityWindow       `json:"window"`
	Diagnosis appObservabilityDiagnosis    `json:"diagnosis"`
}

type appEdgeRouteDecisionEvidenceResponse struct {
	Source       appObservabilitySourceStatus `json:"source"`
	AppID        string                       `json:"app_id"`
	Domain       string                       `json:"domain"`
	Window       appObservabilityWindow       `json:"window"`
	Decisions    []map[string]any             `json:"decisions"`
	MissingLinks []map[string]any             `json:"missing_links"`
}

func (c *Client) GetAppObservabilityMetricsSummary(id string, opts appObservabilityMetricsOptions) (appObservabilityMetricsSummaryResponse, error) {
	return doOpenAPIQuery[appObservabilityMetricsSummaryResponse](c, opGetAppObservabilityMetricsSummary, observabilityWindowQuery(opts.appObservabilityWindowOptions), nil, id)
}

func (c *Client) GetAppObservabilityMetricsTimeseries(id string, opts appObservabilityMetricsOptions, step int) (appObservabilityMetricsTimeseriesResponse, error) {
	values := observabilityWindowQuery(opts.appObservabilityWindowOptions)
	setPositiveIntQuery(values, "step", step)
	return doOpenAPIQuery[appObservabilityMetricsTimeseriesResponse](c, opGetAppObservabilityMetricsTimeseries, values, nil, id)
}

func (c *Client) QueryAppObservabilityMetrics(id string, opts appObservabilityMetricsOptions) (appObservabilityMetricsQueryResponse, error) {
	values := observabilityWindowQuery(opts.appObservabilityWindowOptions, "query", opts.Query)
	return doOpenAPIQuery[appObservabilityMetricsQueryResponse](c, opQueryAppObservabilityMetrics, values, nil, id)
}

func (c *Client) QueryAppObservabilityLogs(id string, opts appObservabilityLogsOptions) (appObservabilityLogsQueryResponse, error) {
	values := observabilityWindowQuery(opts.appObservabilityWindowOptions, "trace_id", opts.TraceID, "grep", opts.Grep, "level", opts.Level)
	setPositiveIntQuery(values, "limit", opts.Limit)
	return doOpenAPIQuery[appObservabilityLogsQueryResponse](c, opQueryAppObservabilityLogs, values, nil, id)
}

func (c *Client) ListAppObservabilityRequests(id string, opts appObservabilityRequestsOptions) (appObservabilityRequestsResponse, error) {
	return doOpenAPIQuery[appObservabilityRequestsResponse](c, opListAppObservabilityRequests, observabilityRequestQuery(opts), nil, id)
}

func (c *Client) StreamAppObservabilityRequests(id string, opts appObservabilityRequestsOptions, handler func(sseEvent) error) error {
	values := observabilityRequestQuery(opts)
	values.Set("follow", "true")
	return c.streamSSEWithOptions(opStreamAppObservabilityRequests.buildURL(values, id), streamSSEOptions{Follow: true}, handler)
}

func (c *Client) GetAppObservabilityTrace(id, traceID string) (appObservabilityTraceResponse, error) {
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		return appObservabilityTraceResponse{}, fmt.Errorf("trace_id is required")
	}
	return doOpenAPI[appObservabilityTraceResponse](c, opGetAppObservabilityTrace, nil, id, traceID)
}

func (c *Client) GetAppObservabilityDiagnosis(id string, opts appObservabilityDiagnosisOptions) (appObservabilityDiagnosisResponse, error) {
	return doOpenAPIQuery[appObservabilityDiagnosisResponse](c, opGetAppObservabilityDiagnosis, observabilityWindowQuery(opts.appObservabilityWindowOptions), nil, id)
}

func (c *Client) ListAppEdgeRouteDecisions(id string, opts appEdgeRouteDecisionOptions) (appEdgeRouteDecisionEvidenceResponse, error) {
	values := observabilityWindowQuery(opts.appObservabilityWindowOptions, "domain", opts.Domain)
	setPositiveIntQuery(values, "limit", opts.Limit)
	return doOpenAPIQuery[appEdgeRouteDecisionEvidenceResponse](c, opListAppEdgeRouteDecisions, values, nil, id)
}

func (c *Client) GetAppRolloutTimeline(id string, opts appRolloutTimelineOptions) (appRolloutTimelineResponse, error) {
	values := queryValues("around", opts.Around)
	if opts.Window > 0 {
		values.Set("window", opts.Window.String())
	}
	return doOpenAPIQuery[appRolloutTimelineResponse](c, opGetAppRolloutTimeline, values, nil, id)
}

func observabilityWindowQuery(opts appObservabilityWindowOptions, extraKV ...string) url.Values {
	return queryValues(append([]string{"since", opts.Since, "until", opts.Until}, extraKV...)...)
}

func observabilityRequestQuery(opts appObservabilityRequestsOptions) url.Values {
	values := observabilityWindowQuery(opts.appObservabilityWindowOptions, "trace_id", opts.TraceID, "path", opts.Path, "status_class", opts.StatusClass)
	setPositiveIntQuery(values, "limit", opts.Limit)
	setBoolTrueQuery(values, "slow", opts.Slow)
	setBoolTrueQuery(values, "errors", opts.Errors)
	return values
}
