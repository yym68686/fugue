package cli

import (
	"encoding/json"
	"fmt"
	"github.com/spf13/cobra"
	"io"
	"strings"
	"time"
)

const defaultAppObservabilityLimit = 200

type appObservabilityExportOptions struct {
	appObservabilityWindowOptions
	Limit            int
	TraceID          string
	IncludeMetrics   bool
	IncludeLogs      bool
	IncludeRequests  bool
	IncludeDiagnosis bool
}

type appObservabilityExportBundle struct {
	Schema     string                                  `json:"schema"`
	ExportedAt string                                  `json:"exported_at"`
	AppID      string                                  `json:"app_id"`
	AppName    string                                  `json:"app_name"`
	Window     appObservabilityWindowOptions           `json:"window"`
	Metrics    *appObservabilityMetricsSummaryResponse `json:"metrics,omitempty"`
	Logs       *appObservabilityLogsQueryResponse      `json:"logs,omitempty"`
	Requests   *appObservabilityRequestsResponse       `json:"requests,omitempty"`
	Trace      *appObservabilityTraceResponse          `json:"trace,omitempty"`
	Diagnosis  *appObservabilityDiagnosisResponse      `json:"diagnosis,omitempty"`
	Warnings   []string                                `json:"warnings,omitempty"`
}

func (c *CLI) newAppObservabilityCommand() *cobra.Command {
	return newGroupCmd("observability",
		"Inspect and export app observability data", []string{"observe"},
		c.newAppObservabilityExportCommand(),
		c.newAppEdgeRouteDecisionsCommand())
}

func (c *CLI) newAppEdgeRouteDecisionsCommand() *cobra.Command {
	opts := appEdgeRouteDecisionOptions{Limit: defaultAppObservabilityLimit}
	cmd := &cobra.Command{
		Use:   "edge-route-decisions <app>",
		Short: "Inspect persisted Edge route-decision evidence for one domain",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.Domain) == "" {
				return fmt.Errorf("--domain is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			response, err := client.ListAppEdgeRouteDecisions(app.ID, opts)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := renderAppObservabilityHeader(c.stdout, response.Source, response.Window); err != nil {
				return err
			}
			return writeKVs(c.stdout, "domain", response.Domain, "decisions", formatInt(len(response.Decisions)), "missing_links", formatInt(len(response.MissingLinks)))
		},
	}
	addAppObservabilityWindowFlags(cmd, &opts.appObservabilityWindowOptions)
	cmd.Flags().StringVar(&opts.Domain, "domain", "", "Exact app domain to correlate")
	cmd.Flags().IntVar(&opts.Limit, "limit", opts.Limit, "Maximum decisions and missing-link alerts to return")
	return cmd
}

func (c *CLI) newAppObservabilityExportCommand() *cobra.Command {
	opts := appObservabilityExportOptions{Limit: defaultAppObservabilityLimit, IncludeMetrics: true, IncludeLogs: true, IncludeRequests: true, IncludeDiagnosis: true}
	cmd := &cobra.Command{
		Use:   "export <app>",
		Short: "Export one app observability bundle as JSON",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			bundle := appObservabilityExportBundle{
				Schema:     "fugue.app_observability_export.v1",
				ExportedAt: time.Now().UTC().Format(time.RFC3339),
				AppID:      app.ID,
				AppName:    app.Name,
				Window:     opts.appObservabilityWindowOptions,
			}
			if opts.IncludeMetrics {
				response, err := client.GetAppObservabilityMetricsSummary(app.ID, appObservabilityMetricsOptions{
					appObservabilityWindowOptions: opts.appObservabilityWindowOptions,
				})
				if err != nil {
					bundle.Warnings = append(bundle.Warnings, "metrics: "+err.Error())
				} else {
					bundle.Metrics = &response
				}
			}
			if opts.IncludeLogs {
				response, err := client.QueryAppObservabilityLogs(app.ID, appObservabilityLogsOptions{appObservabilityWindowOptions: opts.appObservabilityWindowOptions, Limit: opts.Limit})
				if err != nil {
					bundle.Warnings = append(bundle.Warnings, "logs: "+err.Error())
				} else {
					bundle.Logs = &response
				}
			}
			if opts.IncludeRequests {
				response, err := client.ListAppObservabilityRequests(app.ID, appObservabilityRequestsOptions{appObservabilityWindowOptions: opts.appObservabilityWindowOptions, Limit: opts.Limit})
				if err != nil {
					bundle.Warnings = append(bundle.Warnings, "requests: "+err.Error())
				} else {
					bundle.Requests = &response
				}
			}
			if traceID := strings.TrimSpace(opts.TraceID); traceID != "" {
				response, err := client.GetAppObservabilityTrace(app.ID, traceID)
				if err != nil {
					bundle.Warnings = append(bundle.Warnings, "trace: "+err.Error())
				} else {
					bundle.Trace = &response
				}
			}
			if opts.IncludeDiagnosis {
				response, err := client.GetAppObservabilityDiagnosis(app.ID, appObservabilityDiagnosisOptions{
					appObservabilityWindowOptions: opts.appObservabilityWindowOptions,
				})
				if err != nil {
					bundle.Warnings = append(bundle.Warnings, "diagnosis: "+err.Error())
				} else {
					bundle.Diagnosis = &response
				}
			}
			return c.writeJSON(bundle)
		}),
	}
	addAppObservabilityWindowFlags(cmd, &opts.appObservabilityWindowOptions)
	cmd.Flags().IntVar(&opts.Limit, "limit", opts.Limit, "Maximum logs and request summaries to include")
	cmd.Flags().StringVar(&opts.TraceID, "trace", "", "Include one trace waterfall by trace identifier")
	cmd.Flags().BoolVar(&opts.IncludeMetrics, "metrics", opts.IncludeMetrics, "Include metrics summary")
	cmd.Flags().BoolVar(&opts.IncludeLogs, "logs", opts.IncludeLogs, "Include logs")
	cmd.Flags().BoolVar(&opts.IncludeRequests, "requests", opts.IncludeRequests, "Include request summaries")
	cmd.Flags().BoolVar(&opts.IncludeDiagnosis, "diagnosis", opts.IncludeDiagnosis, "Include automatic diagnosis")
	return cmd
}

func (c *CLI) newAppMetricsCommand() *cobra.Command {
	opts := appObservabilityMetricsOptions{}
	cmd := &cobra.Command{
		Use:   "metrics <app>",
		Short: "Show app observability metric summaries",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			if strings.TrimSpace(opts.Query) != "" {
				response, err := client.QueryAppObservabilityMetrics(app.ID, opts)
				if err != nil {
					return err
				}
				return c.renderJSONOr(response, func() error { return renderAppObservabilityMetricsQuery(c.stdout, response) })
			}
			response, err := client.GetAppObservabilityMetricsSummary(app.ID, opts)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return renderAppObservabilityMetricsSummary(c.stdout, response) })
		}),
	}
	addAppObservabilityWindowFlags(cmd, &opts.appObservabilityWindowOptions)
	cmd.Flags().StringVar(&opts.Query, "query", "", "Supported metrics query or alias, such as rpm, error_rate, p95_ttfb_ms, or p95 latency")
	return cmd
}

func (c *CLI) newAppRequestsCommand() *cobra.Command {
	opts := appObservabilityRequestsOptions{Limit: defaultAppObservabilityLimit}
	cmd := &cobra.Command{
		Use:   "requests <app>",
		Short: "List app observability request summaries",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			if opts.Follow {
				return c.streamAppObservabilityRequests(client, app.ID, opts)
			}
			response, err := client.ListAppObservabilityRequests(app.ID, opts)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error {
				return renderAppObservabilityRequests(c.stdout, response, appObservabilityRequestFields(opts.Fields))
			})
		}),
	}
	addAppObservabilityWindowFlags(cmd, &opts.appObservabilityWindowOptions)
	cmd.Flags().IntVar(&opts.Limit, "limit", opts.Limit, "Maximum request summaries to return")
	cmd.Flags().StringVar(&opts.TraceID, "trace", "", "Limit request summaries to one trace identifier")
	cmd.Flags().StringVar(&opts.Path, "path", "", "Limit request summaries to one exact redacted HTTP path")
	cmd.Flags().StringVar(&opts.StatusClass, "status-class", "", "Limit request summaries to one status class")
	cmd.Flags().BoolVar(&opts.Slow, "slow", false, "Only show slow request summaries")
	cmd.Flags().BoolVar(&opts.Errors, "errors", false, "Only show error request summaries")
	cmd.Flags().BoolVar(&opts.Follow, "follow", false, "Follow request summaries from the observability stream")
	cmd.Flags().StringVar(&opts.Fields, "fields", "", "Comma-separated fields to print, for example timestamp,status,duration,summary.stage")
	return cmd
}

func (c *CLI) newAppTracesCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "traces <app> <trace_id>",
		Short: "Show one app observability trace",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			response, err := client.GetAppObservabilityTrace(app.ID, args[1])
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return renderAppObservabilityTrace(c.stdout, response) })
		}),
	}
}

func addAppObservabilityWindowFlags(cmd *cobra.Command, opts *appObservabilityWindowOptions) {
	cmd.Flags().StringVar(&opts.Since, "since", "", "Lower time bound as RFC3339 or relative duration like 1h")
	cmd.Flags().StringVar(&opts.Until, "until", "", "Upper time bound as RFC3339 timestamp")
}

func renderAppObservabilityMetricsSummary(w io.Writer, response appObservabilityMetricsSummaryResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, response.Window))
		out.KVs("metrics", formatInt(len(response.Metrics)))
		if len(response.Metrics) == 0 {
			return
		}
		out.Println()
		out.Do(writeGenericMapTable(out, response.Metrics))
	})
}

func renderAppObservabilityMetricsQuery(w io.Writer, response appObservabilityMetricsQueryResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, response.Window))
		out.KVs("query", strings.TrimSpace(response.Query), "metrics", formatInt(len(response.Metrics)))
		if len(response.Metrics) == 0 {
			return
		}
		out.Println()
		out.Do(writeGenericMapTable(out, response.Metrics))
	})
}

func renderAppObservabilityLogs(w io.Writer, response appObservabilityLogsQueryResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, response.Window))
		out.KVs("logs", formatInt(len(response.Logs)))
		if len(response.Logs) == 0 {
			return
		}
		out.Println()
		out.Do(writeGenericMapTable(out, response.Logs))
	})
}

func renderAppObservabilityRequests(w io.Writer, response appObservabilityRequestsResponse, fields []string) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, response.Window))
		out.KVs("requests", formatInt(len(response.Requests)))
		if len(response.Requests) == 0 {
			return
		}
		out.Println()
		if len(fields) > 0 {
			out.Do(writeAppObservabilityRequestFieldTable(out, response.Requests, fields))
			return
		}
		out.Do(writeGenericMapTable(out, response.Requests))
	})
}

func renderAppObservabilityTrace(w io.Writer, response appObservabilityTraceResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, appObservabilityWindow{}))
		out.KVs("trace_id", response.TraceID, "spans", formatInt(len(response.Spans)))
		if len(response.Spans) == 0 {
			return
		}
		out.Println()
		out.Do(writeGenericMapTable(out, response.Spans))
	})
}

func renderAppObservabilityDiagnosis(w io.Writer, response appObservabilityDiagnosisResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, response.Window))
		out.Do(writeKVs(out, "bottleneck", strings.TrimSpace(response.Diagnosis.Bottleneck), "confidence", fmt.Sprintf("%.2f", response.Diagnosis.Confidence)))
		for _, evidence := range response.Diagnosis.Evidence {
			out.Printf("evidence=%s\n", strings.TrimSpace(evidence))
		}
		for _, action := range response.Diagnosis.NextActions {
			out.Printf("next_action=%s\n", strings.TrimSpace(action))
		}
	})
}

func renderAppObservabilityHeader(w io.Writer, source appObservabilitySourceStatus, window appObservabilityWindow) error {
	pairs := []string{"observability_status", strings.TrimSpace(source.Status), "available", fmt.Sprintf("%t", source.Available), "mode", strings.TrimSpace(source.Mode), "retention", strings.TrimSpace(source.Retention), "active_exporters", strings.Join(source.ActiveExporters, ","), "reason", strings.TrimSpace(source.Reason)}
	appendIf(&pairs, strings.TrimSpace(source.Freshness) != "", "freshness", strings.TrimSpace(source.Freshness))
	appendIf(&pairs, strings.TrimSpace(window.Since) != "" || strings.TrimSpace(window.Until) != "", "since", strings.TrimSpace(window.Since), "until", strings.TrimSpace(window.Until))
	return writeKVs(w, pairs...)
}

func writeGenericMapTable(w io.Writer, rows []map[string]any) error {
	return writeTabTable(w,
		"ROW\tDATA", func(tw *errWriter) {
			for index, row := range rows {
				tw.Printf("%d\t%v\n", index+1, row)
			}
		})
}

type appObservabilityRequestStreamReadyEvent struct {
	Cursor string                       `json:"cursor"`
	Source appObservabilitySourceStatus `json:"source"`
	Window appObservabilityWindow       `json:"window"`
	Follow bool                         `json:"follow"`
}

type appObservabilityRequestStreamRequestEvent struct {
	Cursor  string         `json:"cursor"`
	Request map[string]any `json:"request"`
}

type appObservabilityRequestStreamWarningEvent struct {
	Cursor  string `json:"cursor"`
	Message string `json:"message"`
}

type appObservabilityRequestStreamEndEvent struct {
	Cursor string `json:"cursor"`
	Reason string `json:"reason"`
}

func (c *CLI) streamAppObservabilityRequests(client *Client, appID string, opts appObservabilityRequestsOptions) error {
	if c.wantsJSON() {
		return client.StreamAppObservabilityRequests(appID, opts, func(event sseEvent) error {
			return c.writeStreamJSON(event)
		})
	}
	fields := appObservabilityRequestFields(opts.Fields)
	out := newRuntimeFollowTextOutput(c.stdout, c.progressf)
	headerWritten := false
	err := client.StreamAppObservabilityRequests(appID, opts, func(event sseEvent) error {
		switch event.Event {
		case "ready":
			var payload appObservabilityRequestStreamReadyEvent
			if err := json.Unmarshal(event.Data, &payload); err != nil {
				return err
			}
			c.progressf("observability_status=%s available=%t reason=%s", strings.TrimSpace(payload.Source.Status), payload.Source.Available, strings.TrimSpace(payload.Source.Reason))
		case "request":
			var payload appObservabilityRequestStreamRequestEvent
			if err := json.Unmarshal(event.Data, &payload); err != nil {
				return err
			}
			if !headerWritten {
				if err := out.enqueue(strings.Join(appObservabilityRequestFieldHeaders(fields), "\t")); err != nil {
					return err
				}
				headerWritten = true
			}
			return out.enqueue(appObservabilityRequestFieldLine(payload.Request, fields))
		case "warning":
			var payload appObservabilityRequestStreamWarningEvent
			if err := json.Unmarshal(event.Data, &payload); err != nil {
				return err
			}
			c.progressf("warning=%s", strings.TrimSpace(payload.Message))
		case "end":
			var payload appObservabilityRequestStreamEndEvent
			if err := json.Unmarshal(event.Data, &payload); err != nil {
				return err
			}
			if reason := strings.TrimSpace(payload.Reason); reason != "" {
				c.progressf("end=%s", reason)
			}
		}
		return nil
	})
	if closeErr := out.close(); err == nil {
		err = closeErr
	}
	return err
}

func appObservabilityRequestFields(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	fields := make([]string, 0, len(parts))
	for _, part := range parts {
		field := normalizeAppObservabilityRequestField(part)
		if field != "" {
			fields = append(fields, field)
		}
	}
	return fields
}

func normalizeAppObservabilityRequestField(raw string) string {
	field := strings.TrimSpace(raw)
	switch strings.ToLower(field) {
	case "":
		return ""
	case "status":
		return "status_code"
	case "duration":
		return "duration_ms"
	case "ttft":
		return "ttft_ms"
	case "ttfb":
		return "ttfb_ms"
	default:
		return field
	}
}

func writeAppObservabilityRequestFieldTable(w io.Writer, rows []map[string]any, fields []string) error {
	return writeTabTable(w, "", func(tw *errWriter) {
		tw.Println(strings.Join(appObservabilityRequestFieldHeaders(fields), "\t"))
		for _, row := range rows {
			tw.Println(appObservabilityRequestFieldLine(row, fields))
		}
	})
}

func appObservabilityRequestFieldHeaders(fields []string) []string {
	if len(fields) == 0 {
		fields = []string{"timestamp", "status_code", "duration_ms", "ttfb_ms", "ttft_ms", "route"}
	}
	headers := make([]string, 0, len(fields))
	for _, field := range fields {
		headers = append(headers, strings.ToUpper(strings.ReplaceAll(field, ".", "_")))
	}
	return headers
}

func appObservabilityRequestFieldLine(row map[string]any, fields []string) string {
	if len(fields) == 0 {
		fields = []string{"timestamp", "status_code", "duration_ms", "ttfb_ms", "ttft_ms", "route"}
	}
	values := make([]string, 0, len(fields))
	for _, field := range fields {
		values = append(values, appObservabilityRequestFieldString(row, field))
	}
	return strings.Join(values, "\t")
}

func appObservabilityRequestFieldString(row map[string]any, field string) string {
	value, ok := appObservabilityRequestFieldValue(row, field)
	if !ok || value == nil {
		return ""
	}
	switch typed := value.(type) {
	case string:
		return typed
	case float64:
		return fmt.Sprintf("%.4g", typed)
	case float32:
		return fmt.Sprintf("%.4g", typed)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprint(typed)
	default:
		encoded, err := json.Marshal(typed)
		if err == nil {
			return string(encoded)
		}
		return fmt.Sprint(typed)
	}
}

func appObservabilityRequestFieldValue(row map[string]any, field string) (any, bool) {
	parts := strings.Split(strings.TrimSpace(field), ".")
	if len(parts) == 0 || parts[0] == "" {
		return nil, false
	}
	var current any = row
	for index, part := range parts {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[part]
		if !ok {
			if index == 0 && len(parts) == 1 {
				if summary, ok := row["summary"].(map[string]any); ok {
					current, ok = summary[part]
					if ok {
						return current, true
					}
				}
			}
			return nil, false
		}
	}
	return current, true
}
