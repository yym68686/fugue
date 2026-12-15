package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
)

func (c *CLI) newAdminReleaseCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "release", Short: "Inspect release safety gates"}
	guard := &cobra.Command{Use: "guard", Short: "Inspect release guard decisions"}
	guard.AddCommand(c.newAdminReleaseGuardStatusCommand(), c.newAdminReleaseGuardSignalsCommand())
	cmd.AddCommand(guard, c.newAdminReleaseExplainCommand())
	return cmd
}

func (c *CLI) newAdminReleaseExplainCommand() *cobra.Command {
	opts := struct{ Subject string }{}
	cmd := &cobra.Command{
		Use:   "explain <release-id>",
		Short: "Explain release safety state for a release id",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			status, err := client.GetReleaseGuardStatus(opts.Subject)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"release_id": args[0], "status": status})
			}
			if _, err := fmt.Fprintf(c.stdout, "release_id=%s\n", args[0]); err != nil {
				return err
			}
			return writeReleaseGuardStatus(c.stdout, status)
		}),
	}
	cmd.Flags().StringVar(&opts.Subject, "subject", "", "Optional hostname, app, node, or subsystem scope")
	return cmd
}

func (c *CLI) newAdminReleaseGuardStatusCommand() *cobra.Command {
	opts := struct{ Subject string }{}
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show release guard status",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			status, err := client.GetReleaseGuardStatus(opts.Subject)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"status": status}, func() error { return writeReleaseGuardStatus(c.stdout, status) })
		}),
	}
	cmd.Flags().StringVar(&opts.Subject, "subject", "", "Optional hostname, app, node, or subsystem scope")
	return cmd
}

func (c *CLI) newAdminTrafficSafetyCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "traffic-safety", Short: "Explain service traffic safety gates"}
	opts := struct{ MinHealthyEdges int }{MinHealthyEdges: 1}
	explain := &cobra.Command{
		Use:   "explain <hostname>",
		Short: "Explain whether a hostname has enough healthy eligible edges",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			state, err := client.ExplainTrafficSafety(args[0], opts.MinHealthyEdges)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"state": state}, func() error { return writeTrafficSafetyState(c.stdout, state) })
		}),
	}
	explain.Flags().IntVar(&opts.MinHealthyEdges, "min-healthy-edges", opts.MinHealthyEdges, "Minimum healthy eligible edge nodes required")
	cmd.AddCommand(explain)
	return cmd
}

func (c *CLI) newAdminRequestCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "request", Short: "Explain request attribution"}
	opts := struct{ Since string }{}
	explain := &cobra.Command{
		Use:   "explain <request-id>",
		Short: "Explain one observed request without exposing request body or secrets",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			explain, err := client.ExplainRequest(args[0], opts.Since)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"explain": explain}, func() error { return writeRequestExplain(c.stdout, explain) })
		}),
	}
	explain.Flags().StringVar(&opts.Since, "since", "", "Lookback window such as 24h or RFC3339 timestamp")
	cmd.AddCommand(explain)
	return cmd
}

func writeReleaseGuardStatus(w io.Writer, status model.ReleaseGuardStatus) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("pass", fmt.Sprintf("%t", status.Pass), "block_rollout", fmt.Sprintf("%t", status.BlockRollout), "mode", firstNonEmpty(status.Mode, "-"), "failure_contracts", fmt.Sprintf("%d", status.FailureContractCount), "artifact_kinds", stringsJoin(status.PlatformArtifactKinds), "artifact_validation_failures", fmt.Sprintf("%d", status.PlatformArtifactFailures), "consumer_drift", fmt.Sprintf("%d", status.PlatformConsumerDrift), "gate_policies", fmt.Sprintf("%d", status.GatePolicyCount), "enforced_gates", fmt.Sprintf("%d", status.EnforcedGateCount), "gate_policy_violations", stringsJoin(status.GatePolicyViolations), "release_signals", fmt.Sprintf("%d", len(status.ReleaseSignals)), "blocked_reasons", stringsJoin(status.BlockedReasons), "next_steps", stringsJoin(status.RecommendedOperatorSteps), "generated_at", formatTime(status.GeneratedAt))
		if len(status.RobustnessBaseline.Checks) == 0 {
			return
		}
		out.Println()
		out.Do(writeRobustnessCheckTable(out, status.RobustnessBaseline.Checks))
	})
}

func writeTrafficSafetyState(w io.Writer, state model.ServiceTrafficSafetyState) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("hostname", state.Hostname, "pass", fmt.Sprintf("%t", state.Pass), "healthy_edges", fmt.Sprintf("%d/%d", state.HealthyEdgeCount, state.MinHealthyEdgeCount), "eligible_edge_groups", stringsJoin(state.EligibleEdgeGroups), "hard_gated_edge_groups", stringsJoin(state.HardGatedEdgeGroups), "blockers", stringsJoin(state.Blockers), "route_mode", firstNonEmpty(state.RouteExplain.ServingMode, "-"), "generated_at", formatTime(state.GeneratedAt))
		if len(state.RouteExplain.Routes) == 0 {
			return
		}
		out.Println()
		out.Do(writeEdgeRouteBindingTable(out, state.RouteExplain.Routes))
	})
}

func writeRequestExplain(w io.Writer, r model.RequestExplainResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("request_id", r.RequestID, "found", fmt.Sprint(r.Found), "error_class", firstNonEmpty(r.ErrorClass, "-"),
			"failure_plane", firstNonEmpty(r.FailurePlane, "-"), "secret_safe", fmt.Sprint(r.SecretSafe), "generated_at", formatTime(r.GeneratedAt))
		if r.Found {
			out.KVNonEmpty("edge", r.EdgeID)
			out.KVNonEmpty("edge_group", r.EdgeGroupID)
			out.KVNonEmpty("hostname", r.Hostname)
			out.KVNonEmpty("method", r.Method)
			out.KVNonEmpty("path_prefix", r.PathPrefix)
			out.KVNonEmpty("traffic_class", r.TrafficClass)
			out.KVNonEmpty("route_generation", r.RouteGeneration)
			out.KVIf(r.StatusCode != 0, "status_code", fmt.Sprint(r.StatusCode))
			out.KVIf(!r.SampledAt.IsZero(), "sampled_at", formatTime(r.SampledAt))
			if a := r.TimingAnalysis; a != nil {
				out.KV("longest_observed", stringsJoin(a.LongestObserved))
				out.KVIf(len(a.ShorterObserved) > 0, "shorter_observed", stringsJoin(a.ShorterObserved))
				out.KVIf(len(a.Missing) > 0, "missing", stringsJoin(a.Missing))
				out.KV("next_evidence", stringsJoin(a.NextEvidence))
				out.KV("interpretation", "intervals may overlap, external cause unconfirmed")
			}
			for _, m := range []struct {
				name  string
				value *int64
			}{
				{"request_body_read_bytes", r.RequestBodyReadBytes}, {"request_body_bytes", r.RequestBodyBytes},
				{"dispatch_wait_ms", r.DispatchWaitMS}, {"body_read_block_ms", r.BodyReadBlockMS}, {"file_write_ms", r.FileWriteMS},
				{"first_body_byte_ms", r.FirstBodyByteMS}, {"last_body_byte_ms", r.LastBodyByteMS}, {"max_read_gap_ms", r.MaxReadGapMS},
				{"before_origin_ms", r.BeforeOriginMS}, {"origin_acquire_ms", r.OriginAcquireMS},
				{"origin_dns_ms", r.OriginDNSMS}, {"origin_connect_ms", r.OriginConnectMS},
				{"origin_endpoint_connect_ms", r.OriginEndpointConnectMS}, {"origin_request_write_ms", r.OriginRequestWriteMS},
				{"origin_response_wait_ms", r.OriginResponseWaitMS}, {"origin_ttfb_ms", r.OriginTTFBMS}, {"origin_total_ms", r.OriginTotalMS},
				{"response_write_ms", r.ResponseWriteMS}, {"max_response_write_ms", r.MaxResponseWriteMS},
			} {
				if m.value != nil {
					out.KV(m.name, fmt.Sprint(*m.value))
				}
			}
			if r.UploadEffectiveBPS != nil {
				out.KV("upload_effective", formatBytes(*r.UploadEffectiveBPS)+"/s")
			}
			if r.MinWindowBPS != nil {
				out.KV("min_window", formatBytes(*r.MinWindowBPS)+"/s")
			}
			if r.ClientTCPRTTMS != nil {
				out.KV("client_tcp_rtt_ms", fmt.Sprintf("%.2f", *r.ClientTCPRTTMS))
			}
			if r.ClientTCPRetransRate != nil {
				out.KV("client_tcp_retrans_rate", fmt.Sprintf("%.4f", *r.ClientTCPRetransRate))
			}
			if r.ClientTCPRTORate != nil {
				out.KV("client_tcp_rto_rate", fmt.Sprintf("%.4f", *r.ClientTCPRTORate))
			}
			if r.ClientTCPDeliveryBPS != nil {
				out.KV("client_tcp_delivery", formatBytes(*r.ClientTCPDeliveryBPS)+"/s")
			}
			out.KV("attribution", stringsJoin(r.Attribution))
		}
		if len(r.Evidence) > 0 {
			out.Println()
			out.Do(writeStringMap(out, r.Evidence))
		}
	})
}
