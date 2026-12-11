package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"strings"
	"time"
)

func (c *CLI) newAdminControlPlaneCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "control-plane", Short: "Inspect control-plane readiness gates"}
	database := &cobra.Command{Use: "database", Short: "Migrate the control-plane database storage"}
	database.AddCommand(c.newAdminControlPlaneDatabaseMigrateCommand())
	storeCmd := &cobra.Command{Use: "store", Short: "Inspect and gate control-plane store promotion"}
	storeCmd.AddCommand(c.newAdminControlPlaneStoreStatusCommand(), c.newAdminControlPlaneStorePromoteCommand())
	cmd.AddCommand(storeCmd, database)
	return cmd
}

func (c *CLI) newAdminControlPlaneDatabaseMigrateCommand() *cobra.Command {
	opts := struct {
		StorageClass, StorageSize string
		Replicas                  int
		Wait                      bool
	}{Replicas: 1, Wait: true}
	cmd := &cobra.Command{Use: "migrate-storage", Short: "Migrate the control-plane PostgreSQL storage online", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		if opts.StorageClass == "" {
			return fmt.Errorf("--storage-class is required")
		}
		client, err := c.newClient()
		if err != nil {
			return err
		}
		m, err := doOpenAPIQueryField[model.DatabaseMigration](client, opCreateDatabaseMigration, nil, map[string]any{"kind": "managed-postgres", "resource_id": "control-plane-postgres", "target_storage_class_name": opts.StorageClass, "storage_size": opts.StorageSize, "temporary_replica_count": opts.Replicas}, "migration")
		if err != nil {
			return err
		}
		if opts.Wait {
			for {
				m, err = doOpenAPI[model.DatabaseMigration](client, opGetDatabaseMigration, nil, m.ID)
				if err != nil {
					return err
				}
				if m.Status == model.DatabaseMigrationStatusCompleted || m.Status == model.DatabaseMigrationStatusFailed {
					break
				}
				time.Sleep(5 * time.Second)
			}
		}
		return c.renderJSONOr(map[string]any{"migration": m}, func() error {
			return writeKVs(c.stdout, "migration_id", m.ID, "status", m.Status, "phase", m.Phase, "message", firstNonEmpty(m.ResultMessage, m.ErrorMessage))
		})
	}}
	cmd.Flags().StringVar(&opts.StorageClass, "storage-class", "", "Target storage class")
	cmd.Flags().StringVar(&opts.StorageSize, "storage-size", "", "Target volume size (optional)")
	cmd.Flags().IntVar(&opts.Replicas, "temporary-replica-count", 1, "Temporary standby count")
	cmd.Flags().BoolVar(&opts.Wait, "wait", true, "Wait for migration completion")
	return cmd
}

func (c *CLI) newAdminControlPlaneStoreStatusCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "status", "Show authoritative store status", nil, nil, (*Client).GetControlPlaneStoreStatus, "status", writeControlPlaneStoreStatus)
}

func (c *CLI) newAdminControlPlaneStorePromoteCommand() *cobra.Command {
	opts := cliStorePromoteRequest{}
	cmd := &cobra.Command{
		Use:   "promote",
		Short: "Run or confirm store promotion gates",
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.DryRun == opts.Confirm {
				return fmt.Errorf("set exactly one of --dry-run or --confirm")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			response, err := doOpenAPI[storePromotionResponse](client, opPromoteControlPlaneStore, opts)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeStorePromotion(c.stdout, response.Promotion) })
		},
	}
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", false, "Run promotion gates without cutover")
	cmd.Flags().BoolVar(&opts.Confirm, "confirm", false, "Confirm a previously passing dry-run")
	cmd.Flags().StringVar(&opts.TargetStore, "target-store", "", "Target store identifier")
	cmd.Flags().StringVar(&opts.SourceKind, "source-kind", "", "Source store kind")
	cmd.Flags().StringVar(&opts.SourceFingerprint, "source-fingerprint", "", "Expected source fingerprint")
	cmd.Flags().StringVar(&opts.Generation, "generation", "", "Expected store generation")
	cmd.Flags().StringVar(&opts.BackupRef, "backup-ref", "", "Protective backup path or object ref")
	cmd.Flags().StringVar(&opts.RollbackRef, "rollback-ref", "", "Rollback manifest or restore ref")
	return cmd
}

func (c *CLI) newAdminRoutesCommand() *cobra.Command {
	return newGroupCmd("routes", "Inspect platform route decisions", nil, &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List hostname serving modes",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			routes, err := doOpenAPIQueryField[[]model.RouteServingMode](client, opListRouteServingModes, nil, nil, "routes")
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"routes": routes}, func() error { return writeRouteServingModes(c.stdout, routes) })
		}),
	},
		&cobra.Command{
			Use:   "explain <hostname>",
			Short: "Explain edge selection for a hostname",
			Args:  cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				explain, err := client.ExplainRoute(args[0])
				if err != nil {
					return err
				}
				return c.renderJSONOr(map[string]any{"explain": explain}, func() error { return writeRouteExplain(c.stdout, explain) })
			}),
		})
}

func writeRouteServingModes(w io.Writer, routes []model.RouteServingMode) error {
	return writeTabTable(w,
		"HOSTNAME\tPATH_PREFIX\tMODE\tEDGE_GROUP\tRUNTIME_GROUP\tREASON", func(tw *errWriter) {
			for _, route := range routes {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\n",
					route.Hostname,
					model.NormalizeAppRoutePathPrefix(route.PathPrefix),
					route.ServingMode,
					firstNonEmpty(route.SelectedEdgeGroup, "-"),
					firstNonEmpty(route.RuntimeEdgeGroup, "-"),
					firstNonEmpty(route.Reason, "-"))
			}
		})
}

func (c *CLI) newAdminPlatformCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "platform", Short: "Inspect platform autonomy gates"}
	autonomy := &cobra.Command{Use: "autonomy", Short: "Inspect self-organizing platform status"}
	autonomy.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "Show self-organizing readiness summary",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			status, err := doOpenAPI[model.PlatformAutonomyStatus](client, opGetPlatformAutonomyStatus, nil)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"status": status}, func() error { return writePlatformAutonomyStatus(c.stdout, status) })
		}),
	})
	drillOpts := model.PlatformFailureDrillRequest{DryRun: true}
	drill := &cobra.Command{
		Use:     "failure-drill",
		Aliases: []string{"drill"},
		Short:   "Run a non-destructive self-organizing failure drill",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			report, err := doOpenAPI[model.PlatformFailureDrillReport](client, opRunPlatformFailureDrill, drillOpts)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"report": report}, func() error { return writePlatformFailureDrill(c.stdout, report) })
		}),
	}
	drill.Flags().BoolVar(&drillOpts.DryRun, "dry-run", true, "Only report what would be tested")
	drill.Flags().StringVar(&drillOpts.Target, "target", "", "Control-plane node target or random selector")
	cmd.AddCommand(drill)
	cmd.AddCommand(autonomy)
	return cmd
}

func (c *CLI) newAdminSecurityCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "security", Short: "Inspect token and signing key lifecycle gates"}
	opts := model.KeyRotationPreflightRequest{}
	rotation := &cobra.Command{
		Use:   "key-rotation",
		Short: "Dry-run or stage bundle signing key rotation",
		RunE: func(cmd *cobra.Command, args []string) error {
			if !opts.DryRun && !opts.Stage && !opts.ConfirmRevoke {
				opts.DryRun = true
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			preflight, err := doOpenAPI[model.KeyRotationPreflight](client, opPreflightKeyRotation, opts)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"preflight": preflight}, func() error { return writeKeyRotationPreflight(c.stdout, preflight) })
		},
	}
	rotation.Flags().BoolVar(&opts.DryRun, "dry-run", false, "Check key rotation readiness without changing rollout phase")
	rotation.Flags().BoolVar(&opts.Stage, "stage", false, "Require a staged dual-sign window before rollout")
	rotation.Flags().BoolVar(&opts.ConfirmRevoke, "confirm-revoke", false, "Require all nodes to accept the new key before revoking the previous key")
	rotation.Flags().StringVar(&opts.NewKeyID, "new-key-id", "", "Expected active bundle signing key id")
	rotation.Flags().StringVar(&opts.PreviousKeyID, "previous-key-id", "", "Expected previous bundle signing key id")
	cmd.AddCommand(rotation)
	return cmd
}

func writeControlPlaneStoreStatus(w io.Writer, status model.ControlPlaneStoreStatus) error {
	if err := writeKVs(w, "authoritative_store", status.AuthoritativeStore, "store_generation", status.StoreGeneration, "source_fingerprint", status.SourceFingerprint, "permission_verification", status.PermissionVerificationStatus, "restore_readiness", status.RestoreReadiness, "block_rollout", fmt.Sprintf("%t", status.BlockRollout), "gate_reason", firstNonEmpty(status.GateReason, "-")); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(w)
	return writeInvariantChecks(w, status.Invariants)
}

func writeStorePromotion(w io.Writer, promotion model.StorePromotion) error {
	return writeKVs(w, "id", promotion.ID, "target_store", promotion.TargetStore, "generation", promotion.Generation, "status", promotion.Status, "dry_run", fmt.Sprintf("%t", promotion.DryRun), "message", firstNonEmpty(promotion.Message, "-"))
}

func writeRouteExplain(w io.Writer, explain model.RouteExplainResponse) error {
	return writeOut(w, func(out *errWriter) {
		pairs := []string{"hostname", explain.Hostname, "serving_mode", explain.ServingMode, "fallback_chain", stringsJoin(explain.FallbackChain), "reasons", stringsJoin(explain.Reasons)}
		if publication := explain.TrafficRelease; publication != nil {
			pairs = append(pairs, "published_traffic_release", publication.ReleaseID, "published_channel", publication.ReleaseChannel, "published_route_sequence", fmt.Sprint(publication.RouteArtifactSequence))
		}
		for _, selection := range explain.PublishedRoutes {
			weights := make([]string, 0, len(selection.ReleaseWeights))
			for _, target := range selection.ReleaseWeights {
				weights = append(weights, fmt.Sprintf("%s:%d%%", target.ReleaseID, target.Weight))
			}
			pairs = append(pairs, "signed_route_target", fmt.Sprintf("%s status=%s upstream_in_bundle=%t %s", selection.PathPrefix, selection.Status, selection.HasUpstream, stringsJoin(weights)))
		}
		if explain.Route != nil {
			pairs = append(pairs, "selected_edge_group", firstNonEmpty(explain.Route.SelectedEdgeGroup, "-"), "runtime_edge_group", firstNonEmpty(explain.Route.RuntimeEdgeGroup, "-"), "fallback_reason", firstNonEmpty(explain.Route.FallbackReason, "-"))
		}
		out.KVs(pairs...)
		if len(explain.Routes) == 0 {
			return
		}
		out.Println()
		out.Do(writeEdgeRouteBindingTable(out, explain.Routes))
	})
}

func writeEdgeRouteBindingTable(w io.Writer, routes []model.EdgeRouteBinding) error {
	return writeTabTable(w,
		"PATH_PREFIX\tEDGE_GROUP\tRUNTIME_GROUP\tKIND\tPOLICY\tSTATUS\tTLS\tUPSTREAM\tREASON", func(tw *errWriter) {
			for _, route := range routes {
				reason := strings.Join(routeExplainRouteReasons(route), "; ")
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					model.NormalizeAppRoutePathPrefix(route.PathPrefix),
					firstNonEmpty(route.EdgeGroupID, "-"),
					firstNonEmpty(route.RuntimeEdgeGroupID, route.RuntimeEdgeGroup, "-"),
					firstNonEmpty(route.RouteKind, "-"),
					firstNonEmpty(route.RoutePolicy, "-"),
					firstNonEmpty(route.Status, "-"),
					firstNonEmpty(route.TLSPolicy, "-"),
					firstNonEmpty(route.UpstreamURL, "-"),
					firstNonEmpty(reason, "-"))
			}
		})
}

func routeExplainRouteReasons(route model.EdgeRouteBinding) []string {
	out := []string{}
	for _, value := range []string{route.SelectionReason, route.FallbackReason, route.StatusReason} {
		value = strings.TrimSpace(value)
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func writePlatformAutonomyStatus(w io.Writer, status model.PlatformAutonomyStatus) error {
	if err := writeKVs(w, "pass", fmt.Sprintf("%t", status.Pass), "block_rollout", fmt.Sprintf("%t", status.BlockRollout), "control_plane_store", status.ControlPlaneStore.RestoreReadiness, "discovery_bundle", status.DiscoveryBundle, "node_policy", status.NodePolicy, "edge", status.Edge, "dns", status.DNS, "registry", status.Registry, "headscale", status.Headscale, "route_fallback", status.RouteFallback, "autonomy_mode", status.Controls.Mode, "global_kill_switch", fmt.Sprintf("%t", status.Controls.GlobalKillSwitch), "disabled_nodes", stringsJoin(status.Controls.DisabledNodes), "disabled_services", stringsJoin(status.Controls.DisabledServices), "blast_radius_cap", firstNonEmpty(status.Controls.BlastRadiusCap, "-"), "rollback_path", firstNonEmpty(status.Controls.RollbackPath, "-"), "automatic_repair", fmt.Sprintf("%t", status.Controls.AutomaticRepairEnabled), "quarantine", fmt.Sprintf("%t", status.Controls.QuarantineEnabled), "dns_filtering", fmt.Sprintf("%t", status.Controls.DNSFilteringEnabled), "peer_overlay", fmt.Sprintf("%t", status.Controls.PeerOverlayEnabled), "endpoint_fallback", fmt.Sprintf("%t", status.Controls.EndpointFallbackEnabled)); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(w)
	return writeInvariantChecks(w, status.Checks)
}

func writePlatformFailureDrill(w io.Writer, report model.PlatformFailureDrillReport) error {
	if err := writeKVs(w, "id", report.ID, "target", report.Target, "dry_run", fmt.Sprintf("%t", report.DryRun), "status", report.Status, "block_rollout", fmt.Sprintf("%t", report.BlockRollout), "report_ref", report.ReportRef, "backlog", stringsJoin(report.Backlog)); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(w)
	return writeInvariantChecks(w, report.Checks)
}

func writeKeyRotationPreflight(w io.Writer, preflight model.KeyRotationPreflight) error {
	if err := writeKVs(w, "dry_run", fmt.Sprintf("%t", preflight.DryRun), "stage", fmt.Sprintf("%t", preflight.Stage), "confirm_revoke", fmt.Sprintf("%t", preflight.ConfirmRevoke), "current_key_id", preflight.CurrentKeyID, "new_key_id", preflight.NewKeyID, "previous_key_id", preflight.PreviousKeyID, "can_stage", fmt.Sprintf("%t", preflight.CanStage), "can_revoke_previous", fmt.Sprintf("%t", preflight.CanRevokePrevious), "block_rollout", fmt.Sprintf("%t", preflight.BlockRollout)); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(w)
	return writeInvariantChecks(w, preflight.Checks)
}

func writeInvariantChecks(w io.Writer, checks []model.StoreInvariantCheck) error {
	return writeTabTable(w,
		"CHECK\tPASS\tCOUNT\tMESSAGE", func(tw *errWriter) {
			for _, check := range checks {
				tw.Printf("%s\t%t\t%d\t%s\n", check.Name, check.Pass, check.Count, firstNonEmpty(check.Message, "-"))
			}
		})
}

func stringsJoin(values []string) string {
	if len(values) == 0 {
		return "-"
	}
	return strings.Join(values, ",")
}
