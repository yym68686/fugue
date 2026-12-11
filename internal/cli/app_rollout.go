package cli

import (
	"fmt"
	"github.com/spf13/cobra"
	"io"
	"strings"
	"time"
)

type appRolloutTimelineCommandOptions struct {
	Around string
	Window time.Duration
}

func (c *CLI) newAppRolloutCommand() *cobra.Command {
	return newGroupCmd("rollout",
		"Inspect app rollout history and live state", nil, c.newRolloutPolicyCommand(), c.newAppRolloutTimelineCommand())
}

func (c *CLI) newAppRolloutTimelineCommand() *cobra.Command {
	opts := appRolloutTimelineCommandOptions{Window: 10 * time.Minute}
	cmd := &cobra.Command{
		Use:   "timeline <app>",
		Short: "Summarize rollout operations, Kubernetes state, endpoint samples, and 5xx around a request or time",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.Around) == "" {
				return fmt.Errorf("--around is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			app, err := c.resolveNamedApp(client, args[0])
			if err != nil {
				return err
			}
			response, err := client.GetAppRolloutTimeline(app.ID, appRolloutTimelineOptions{Around: opts.Around, Window: opts.Window})
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return renderAppRolloutTimeline(c.stdout, response) })
		},
	}
	cmd.Flags().StringVar(&opts.Around, "around", "", "Request id, trace id, or RFC3339 timestamp to center the timeline")
	cmd.Flags().DurationVar(&opts.Window, "window", opts.Window, "Duration on each side of --around")
	return cmd
}

func renderAppRolloutTimeline(w io.Writer, response appRolloutTimelineResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(renderAppObservabilityHeader(out, response.Source, response.Window))
		out.Do(writeKVs(out, "around", strings.TrimSpace(fmt.Sprint(response.Around["value"])), "around_kind", strings.TrimSpace(fmt.Sprint(response.Around["kind"])), "around_time", strings.TrimSpace(fmt.Sprint(response.Around["time"])), "operations", formatInt(len(response.Operations)), "events", formatInt(len(response.Events)), "requests_5xx", formatInt(len(response.Requests5xx))))
		if endpoints := mapField(response.Kubernetes, "endpoints"); len(endpoints) > 0 {
			out.Do(writeKVs(out, "service_name", strings.TrimSpace(fmt.Sprint(endpoints["service_name"])), "endpoint_source", strings.TrimSpace(fmt.Sprint(endpoints["source"])), "ready_endpoints", strings.TrimSpace(fmt.Sprint(endpoints["ready_endpoints"])), "total_endpoints", strings.TrimSpace(fmt.Sprint(endpoints["total_endpoints"]))))
		}
		for _, warning := range response.Warnings {
			out.Printf("warning=%s\n", strings.TrimSpace(warning))
		}
		out.Do(renderTimelineSection(out, "operations", response.Operations))
		out.Do(renderTimelineSection(out, "rollout_events", response.Events))
		out.Do(renderTimelineSection(out, "requests_5xx", response.Requests5xx))
		if deployment := mapField(response.Kubernetes, "deployment"); len(deployment) > 0 {
			out.Println("\ndeployment")
			out.Do(writeKVs(out, "name", strings.TrimSpace(fmt.Sprint(deployment["name"])), "strategy", strings.TrimSpace(fmt.Sprint(deployment["strategy"])), "ready_replicas", strings.TrimSpace(fmt.Sprint(deployment["ready_replicas"])), "available_replicas", strings.TrimSpace(fmt.Sprint(deployment["available_replicas"])), "unavailable_replicas", strings.TrimSpace(fmt.Sprint(deployment["unavailable_replicas"]))))
		}
		out.Do(renderTimelineSection(out, "replica_sets", mapSliceField(response.Kubernetes, "replica_sets")))
		out.Do(renderTimelineSection(out, "pods", mapSliceField(response.Kubernetes, "pods")))
		out.Do(renderTimelineSection(out, "drain", mapSliceField(response.Kubernetes, "drain")))
		out.Do(renderTimelineSection(out, "kubernetes_events", mapSliceField(response.Kubernetes, "events")))
	})
}

func renderTimelineSection(w io.Writer, title string, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(w, "\n%s\n", title); err != nil {
		return err
	}
	return writeGenericMapTable(w, rows)
}

func mapField(values map[string]any, key string) map[string]any {
	if len(values) == 0 {
		return nil
	}
	if direct, ok := values[key].(map[string]any); ok {
		return direct
	}
	if raw, ok := values[key].(map[string]interface{}); ok {
		out := make(map[string]any, len(raw))
		for key, value := range raw {
			out[key] = value
		}
		return out
	}
	return nil
}

func mapSliceField(values map[string]any, key string) []map[string]any {
	if len(values) == 0 {
		return nil
	}
	if direct, ok := values[key].([]map[string]any); ok {
		return direct
	}
	rawItems, ok := values[key].([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(rawItems))
	for _, raw := range rawItems {
		if item, ok := raw.(map[string]any); ok {
			out = append(out, item)
		}
	}
	return out
}
