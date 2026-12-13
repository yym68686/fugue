package cli

import (
	"context"
	"encoding/json"
	"fmt"
	climonitor "fugue/internal/cli/monitor"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"
)

func (c *CLI) newOpsCommand() *cobra.Command {
	return newGroupCmd("operation",
		"Inspect operations and audit activity", []string{"ops", "operations"},
		c.newOpsListCommand(),
		c.newOperationRecoverCommand(),
		c.newOpsShowCommand(),
		c.newOpsResultCommand(),
		c.newOpsCancelCommand(),
		c.newOpsExplainCommand(),
		c.newOpsEvidenceCommand(),
		c.newOpsTimelineCommand(),
		c.newOpsDebugBundleCommand(),
		c.newOpsWatchCommand(),
		c.newOperationWaitCommand(),
		c.newOpsAuditCommand())
}

func (c *CLI) newOpsCancelCommand() *cobra.Command {
	opts := struct {
		Confirm bool
		Message string
	}{}
	cmd := &cobra.Command{
		Use:   "cancel <operation>",
		Short: "Cancel a pending operation before execution",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !opts.Confirm {
				return fmt.Errorf("operation cancel changes control-plane state; rerun with --confirm")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			op, err := client.CancelOperation(args[0], opts.Message)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"operation": redactOperationForOutput(op)})
			}
			_, err = fmt.Fprintf(c.stdout, "operation=%s\nstatus=%s\nmessage=%s\n", op.ID, op.Status, op.ResultMessage)
			return err
		},
	}
	cmd.Flags().BoolVar(&opts.Confirm, "confirm", false, "Confirm canceling the pending operation")
	cmd.Flags().StringVar(&opts.Message, "message", "", "Optional cancellation reason")
	return cmd
}

func (c *CLI) newOpsEvidenceCommand() *cobra.Command {
	opts := struct {
		IncludePayload bool
	}{}
	cmd := &cobra.Command{
		Use:   "evidence <operation>",
		Short: "Show durable evidence captured for an operation",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			evidence, err := client.GetOperationEvidence(args[0], opts.IncludePayload)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"evidence": evidence}, func() error { return writeOperationEvidenceTable(c.stdout, evidence) })
		}),
	}
	cmd.Flags().BoolVar(&opts.IncludePayload, "include-payload", false, "Include structured evidence payloads")
	return cmd
}

func (c *CLI) newOpsTimelineCommand() *cobra.Command {
	opts := struct {
		IncludePayload bool
	}{}
	cmd := &cobra.Command{
		Use:   "timeline <operation>",
		Short: "Show an operation timeline with captured evidence",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			timeline, err := client.GetOperationTimeline(args[0], opts.IncludePayload)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"timeline": timeline}, func() error { return writeOperationTimelineTable(c.stdout, timeline) })
		}),
	}
	cmd.Flags().BoolVar(&opts.IncludePayload, "include-payload", false, "Include structured timeline payloads")
	return cmd
}

func (c *CLI) newOpsDebugBundleCommand() *cobra.Command {
	opts := struct {
		Output string
	}{}
	cmd := &cobra.Command{
		Use:   "debug-bundle <operation>",
		Short: "Export a redacted operation debug bundle",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			bundle, err := doOpenAPI[model.OperationDebugBundle](client, opGetOperationDebugBundle, nil, args[0])
			if err != nil {
				return err
			}
			if strings.TrimSpace(opts.Output) != "" {
				if shouldWriteZipBundle(opts.Output) {
					data, err := client.GetOperationDebugBundleZip(args[0])
					if err != nil {
						return err
					}
					if err := writeBytesFile(opts.Output, data); err != nil {
						return err
					}
				} else if err := writeJSONFile(opts.Output, bundle); err != nil {
					return err
				}
				if c.wantsJSON() {
					return c.writeJSON(map[string]any{"output": opts.Output})
				}
				_, err := fmt.Fprintf(c.stdout, "wrote debug bundle: %s\n", opts.Output)
				return err
			}
			return c.writeJSON(map[string]any{"bundle": bundle})
		}),
	}
	cmd.Flags().StringVar(&opts.Output, "output", "", "Write the debug bundle JSON to a local file")
	return cmd
}

func (c *CLI) newOpsListCommand() *cobra.Command {
	opts := struct {
		App         string
		Project     string
		Types       []string
		Statuses    []string
		Limit       int
		All         bool
		ShowSecrets bool
	}{}
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list", "history"},
		Short:   "List operations",
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.App) != "" && strings.TrimSpace(opts.Project) != "" {
				return fmt.Errorf("--app and --project cannot be used together")
			}
			if opts.All && opts.Limit > 0 {
				return fmt.Errorf("--all and --limit cannot be used together")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			var (
				appID           string
				tenantIDFilter  string
				projectIDFilter string
				operations      []model.Operation
				appInventory    []model.App
			)
			tenantIDFilter, projectIDFilter, err = c.resolveFilterSelections(client)
			if err != nil {
				return err
			}
			if strings.TrimSpace(opts.Project) != "" {
				projectRef := strings.TrimSpace(opts.Project)
				if isProjectIDReference(projectRef) {
					projectIDFilter = projectRef
				} else {
					project, err := c.resolveNamedProject(client, projectRef)
					if err != nil {
						return err
					}
					projectIDFilter = project.ID
					if strings.TrimSpace(tenantIDFilter) == "" {
						tenantIDFilter = strings.TrimSpace(project.TenantID)
					}
				}
			}
			if strings.TrimSpace(opts.App) != "" {
				app, err := c.resolveNamedApp(client, opts.App)
				if err != nil {
					return err
				}
				appID = app.ID
				if !c.wantsJSON() {
					appInventory = []model.App{app}
				}
			}
			limit := resolveOperationListLimit(opts.Limit, opts.All, c.wantsJSON())
			operations, err = client.ListOperationsFiltered(listOperationsOptions{AppID: appID, TenantID: tenantIDFilter, ProjectID: projectIDFilter, Types: opts.Types, Statuses: opts.Statuses, Limit: limit})
			if err != nil {
				return err
			}
			sortOperationsNewestFirst(operations)
			if limit > 0 && len(operations) > limit {
				operations = operations[:limit]
			}
			if !opts.ShowSecrets {
				operations = redactOperationsForOutput(operations)
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"operations": operations})
			}
			if err := writeOperationTableWithApps(c.stdout, operations, mapAppNames(appInventory)); err != nil {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&opts.App, "app", "", "Limit operations to one app")
	cmd.Flags().StringVar(&opts.Project, "project", "", "Limit operations to one project")
	cmd.Flags().StringSliceVar(&opts.Types, "type", nil, "Limit operations to one or more operation types")
	cmd.Flags().StringSliceVar(&opts.Statuses, "status", nil, "Limit operations to one or more statuses")
	cmd.Flags().IntVar(&opts.Limit, "limit", 0, "Maximum number of operations to show")
	cmd.Flags().BoolVar(&opts.All, "all", false, "Show the full operation list without the default text-mode limit")
	cmd.Flags().BoolVar(&opts.ShowSecrets, "show-secrets", false, "Show env values, passwords, and other sensitive fields")
	return cmd
}

func (c *CLI) newOpsShowCommand() *cobra.Command {
	opts := struct {
		ShowSecrets bool
	}{}
	cmd := &cobra.Command{
		Use:     "show <operation>",
		Aliases: []string{"get", "status"},
		Short:   "Show one operation",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			op, err := client.GetOperation(args[0])
			if err != nil {
				return err
			}
			diagnosis, err := c.tryLoadOperationDiagnosis(client, op)
			if err != nil {
				return err
			}
			if !opts.ShowSecrets {
				op = redactOperationForOutput(op)
			}
			if c.wantsJSON() {
				payload := map[string]any{"operation": op}
				if diagnosis != nil {
					payload["diagnosis"] = diagnosis
				}
				return c.writeJSON(payload)
			}
			return renderOperationWithDiagnosis(c.stdout, op, diagnosis)
		}),
	}
	cmd.Flags().BoolVar(&opts.ShowSecrets, "show-secrets", false, "Show env values, passwords, and other sensitive fields")
	return cmd
}

func (c *CLI) newOpsExplainCommand() *cobra.Command {
	opts := struct {
		ShowSecrets bool
	}{}
	cmd := &cobra.Command{
		Use:     "explain <operation>",
		Aliases: []string{"diagnose"},
		Short:   "Explain why an operation is pending, waiting, or failed",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			op, err := client.GetOperation(args[0])
			if err != nil {
				return err
			}
			diagnosis, err := client.GetOperationDiagnosis(op.ID)
			if err != nil {
				return err
			}
			if !opts.ShowSecrets {
				op = redactOperationForOutput(op)
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"operation": op, "diagnosis": diagnosis})
			}
			if c.shouldUseRichText() {
				return c.renderRichOperationExplain(buildOperationTimelineView([]model.Operation{op}), buildOperationDiagnosisEvidenceView(diagnosis))
			}
			return renderOperationWithDiagnosis(c.stdout, op, &diagnosis)
		}),
	}
	cmd.Flags().BoolVar(&opts.ShowSecrets, "show-secrets", false, "Show env values, passwords, and other sensitive fields")
	return cmd
}

func (c *CLI) newOpsWatchCommand() *cobra.Command {
	opts := struct {
		App         string
		ShowSecrets bool
		Monitor     monitorOptions
	}{Monitor: monitorOptions{Interval: 2 * time.Second}}
	cmd := &cobra.Command{
		Use:   "watch [operation]",
		Short: "Watch an operation until it completes",
		Args:  cobra.MaximumNArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			var op model.Operation
			var err error
			switch {
			case len(args) == 1:
				op, err = client.GetOperation(args[0])
			case strings.TrimSpace(opts.App) != "":
				appID, resolveErr := c.resolveOpsAppID(client, opts.App)
				if resolveErr != nil {
					return resolveErr
				}
				operations, listErr := client.ListOperations(appID)
				if listErr != nil {
					return listErr
				}
				op, err = latestOperation(operations)
			default:
				return fmt.Errorf("operation id or --app is required")
			}
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				finalOps, err := c.waitForOperations(client, []model.Operation{op})
				if err != nil {
					return err
				}
				if len(finalOps) > 0 {
					op = finalOps[0]
				}
				if !opts.ShowSecrets {
					op = redactOperationForOutput(op)
				}
				return c.writeJSON(map[string]any{"operation": op})
			}
			if opts.Monitor.Once || !c.shouldUseInteractiveMonitor(opts.Monitor.Plain) {
				if !opts.Monitor.Once {
					c.progressf("watch_fallback=plain_snapshot reason=non_interactive")
				}
				if !opts.ShowSecrets {
					op = redactOperationForOutput(op)
				}
				return c.renderMonitorSnapshot(buildOperationMonitorSnapshot(op, opts.Monitor))
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			return c.watchOperationMonitor(ctx, client, op.ID, opts.Monitor, opts.ShowSecrets)
		}),
	}
	cmd.Flags().StringVar(&opts.App, "app", "", "Watch the most recent operation for an app")
	cmd.Flags().BoolVar(&opts.ShowSecrets, "show-secrets", false, "Show env values, passwords, and other sensitive fields")
	cmd.Flags().DurationVar(&opts.Monitor.Interval, "interval", opts.Monitor.Interval, "Monitor refresh interval")
	cmd.Flags().BoolVar(&opts.Monitor.Once, "once", false, "Render one monitor snapshot and exit")
	cmd.Flags().BoolVar(&opts.Monitor.Plain, "plain", false, "Force plain monitor output without interactive terminal mode")
	cmd.Flags().BoolVar(&opts.Monitor.AltScreen, "alt-screen", false, "Use the alternate screen for interactive monitor output")
	cmd.Flags().StringVar(&opts.Monitor.Filter, "filter", "", "Filter monitor table rows")
	cmd.Flags().StringVar(&opts.Monitor.Search, "search", "", "Search monitor table rows")
	cmd.Flags().StringVar(&opts.Monitor.Sort, "sort", "", "Sort monitor table rows by column")
	return cmd
}

func (c *CLI) watchOperationMonitor(ctx context.Context, client *Client, operationID string, opts monitorOptions, showSecrets bool) error {
	if opts.Interval <= 0 {
		opts.Interval = 2 * time.Second
	}
	session := climonitor.Session{Controls: monitorControls(opts)}
	for {
		op, err := client.GetOperation(operationID)
		if err != nil {
			if session.HaveLast {
				if renderErr := c.renderMonitorSnapshot(session.SnapshotWithError(err, time.Now().UTC())); renderErr != nil {
					return renderErr
				}
				if waitErr := waitMonitorInterval(ctx, opts.Interval); waitErr != nil {
					return c.printMonitorSummary(session.Last)
				}
				continue
			}
			return err
		}
		if !showSecrets {
			op = redactOperationForOutput(op)
		}
		snapshot := buildOperationMonitorSnapshot(op, opts)
		if session.Accept(snapshot) {
			if err := c.renderMonitorSnapshot(snapshot); err != nil {
				return err
			}
		}
		if operationMonitorDone(op) {
			return c.printMonitorSummary(snapshot)
		}
		if err := waitMonitorInterval(ctx, opts.Interval); err != nil {
			return c.printMonitorSummary(snapshot)
		}
	}
}

func waitMonitorInterval(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *CLI) printMonitorSummary(snapshot climonitor.Snapshot) error {
	lines := climonitor.CtrlCSummary(snapshot)
	if len(lines) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(c.stderr, strings.Join(lines, " ")); err != nil {
		return err
	}
	return nil
}

func operationMonitorDone(op model.Operation) bool {
	switch strings.ToLower(strings.TrimSpace(op.Status)) {
	case model.OperationStatusCompleted, model.OperationStatusFailed, "cancelled", "canceled":
		return true
	default:
		return false
	}
}

func (c *CLI) newOpsAuditCommand() *cobra.Command {
	var requestID string
	cmd := &cobra.Command{
		Use:     "audit",
		Aliases: []string{"events"},
		Short:   "List audit events",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			events, err := client.ListAuditEventsByRequestID(requestID)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"audit_events": events}, func() error { return writeAuditEventTable(c.stdout, events) })
		}),
	}
	cmd.Flags().StringVar(&requestID, "request-id", "", "Filter by the exact server-issued request ID")
	return cmd
}

func (c *CLI) resolveOpsAppID(client *Client, appRef string) (string, error) {
	if strings.TrimSpace(appRef) == "" {
		return "", nil
	}
	app, err := c.resolveNamedApp(client, appRef)
	if err != nil {
		return "", err
	}
	return app.ID, nil
}

func latestOperation(operations []model.Operation) (model.Operation, error) {
	if len(operations) == 0 {
		return model.Operation{}, fmt.Errorf("no operations found")
	}
	sorted := append([]model.Operation(nil), operations...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].CreatedAt.After(sorted[j].CreatedAt)
	})
	return sorted[0], nil
}

func redactOperationsForOutput(operations []model.Operation) []model.Operation {
	if len(operations) == 0 {
		return nil
	}
	out := make([]model.Operation, 0, len(operations))
	for _, operation := range operations {
		out = append(out, redactOperationForOutput(operation))
	}
	return out
}

func writeOperationEvidenceTable(w io.Writer, evidence []model.OperationEvidence) error {
	return writeTabTable(w,
		"COLLECTED_AT\tEVIDENCE\tTYPE\tSEVERITY\tCONFIDENCE\tSUBJECT\tSUMMARY", func(tw *errWriter) {
			for _, item := range evidence {
				subject := firstNonEmpty(item.PodName, item.DeploymentName, item.ReplicaSetName, item.SubjectName, item.OperationID)
				if item.ContainerName != "" {
					subject += "/" + item.ContainerName
				}
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					formatTime(item.CollectedAt),
					item.ID,
					item.Type,
					item.Severity,
					item.Confidence,
					subject,
					oneLine(item.Summary))
			}
		})
}

func writeOperationTimelineTable(w io.Writer, timeline []model.OperationTimelineEntry) error {
	return writeTabTable(w,
		"AT\tTYPE\tSEVERITY\tCONFIDENCE\tEVIDENCE\tSUMMARY", func(tw *errWriter) {
			for _, entry := range timeline {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\n",
					formatTime(entry.At),
					entry.Type,
					entry.Severity,
					entry.Confidence,
					entry.EvidenceID,
					oneLine(entry.Summary))
			}
		})
}

func writeBytesFile(path string, data []byte) error {
	return os.WriteFile(strings.TrimSpace(path), data, 0o600)
}

func shouldWriteZipBundle(path string) bool {
	return strings.HasSuffix(strings.ToLower(strings.TrimSpace(path)), ".zip")
}

func writeJSONFile(path string, payload any) error {
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal debug bundle: %w", err)
	}
	return os.WriteFile(strings.TrimSpace(path), append(data, '\n'), 0o600)
}

func oneLine(value string) string {
	value = strings.TrimSpace(value)
	value = strings.ReplaceAll(value, "\r", " ")
	value = strings.ReplaceAll(value, "\n", " ")
	return strings.Join(strings.Fields(value), " ")
}

func renderOperationWithDiagnosis(w io.Writer, op model.Operation, diagnosis *model.OperationDiagnosis) error {
	return writeOut(w, func(out *errWriter) {
		pairs := []string{"operation_id", op.ID, "status", op.Status, "type", op.Type, "app_id", op.AppID, "execution_mode", op.ExecutionMode, "requested_by_type", op.RequestedByType, "requested_by_id", op.RequestedByID, "source_runtime_id", op.SourceRuntimeID, "target_runtime_id", op.TargetRuntimeID, "assigned_runtime_id", op.AssignedRuntimeID, "result_message", op.ResultMessage, "error_message", op.ErrorMessage, "created_at", formatTime(op.CreatedAt), "updated_at", formatTime(op.UpdatedAt), "started_at", formatOptionalTimePtr(op.StartedAt), "completed_at", formatOptionalTimePtr(op.CompletedAt)}
		if op.DesiredReplicas != nil {
			pairs = append(pairs, "desired_replicas", fmt.Sprintf("%d", *op.DesiredReplicas))
		}
		if timing := formatOperationTimingSegments(op.ControllerTimingSegments); timing != "" {
			pairs = append(pairs, "controller_timing", timing)
		}
		if diagnosis != nil {
			pairs = append(pairs, "diagnosis_category", diagnosis.Category, "diagnosis_confidence", diagnosis.Confidence, "diagnosis_primary_evidence_id", diagnosis.PrimaryEvidenceID, "diagnosis_summary", diagnosis.Summary, "diagnosis_hint", diagnosis.Hint, "diagnosis_service", diagnosis.Service)
			appendIf(&pairs, diagnosis.QueueDecision != "", "queue_decision", diagnosis.QueueDecision)
			appendIf(&pairs, diagnosis.InterruptionPolicy != "", "interruption_policy", diagnosis.InterruptionPolicy)
			if diagnosis.RetryAt != nil {
				pairs = append(pairs, "retry_at", diagnosis.RetryAt.UTC().Format(time.RFC3339Nano))
			}
			if len(diagnosis.DependencyChain) > 0 {
				pairs = append(pairs, "diagnosis_dependency_chain", strings.Join(diagnosis.DependencyChain, " -> "))
			}
			if blockedBy := formatOperationDiagnosisBlockedBy(diagnosis.BlockedBy); blockedBy != "" {
				pairs = append(pairs, "diagnosis_blocked_by", blockedBy)
			}
		}
		out.KVs(pairs...)
		if diagnosis == nil {
			return
		}
		for _, evidence := range diagnosis.Evidence {
			out.Printf("evidence=%s\n", evidence)
		}
		if diagnosis.ControllerLane != nil {
			out.Println()
			out.Println("[controller_lane]")
			out.Do(writeOperationControllerLane(out, *diagnosis.ControllerLane))
		}
		if diagnosis.BuilderPlacement == nil {
			return
		}
		out.Println()
		out.Println("[builder_placement]")
		out.KVs("profile", strings.TrimSpace(diagnosis.BuilderPlacement.Profile), "build_strategy", strings.TrimSpace(diagnosis.BuilderPlacement.BuildStrategy), "demand", formatBuilderResourceSnapshot(diagnosis.BuilderPlacement.Demand), "required_node_labels", formatStringMapInline(diagnosis.BuilderPlacement.RequiredNodeLabels), "active_reservations", formatInt(len(diagnosis.BuilderPlacement.Reservations)), "active_locks", formatInt(len(diagnosis.BuilderPlacement.Locks)))
		if len(diagnosis.BuilderPlacement.Reservations) > 0 {
			out.Println()
			out.Println("[builder_reservations]")
			out.Do(writeBuilderReservationTable(out, diagnosis.BuilderPlacement.Reservations))
		}
		if len(diagnosis.BuilderPlacement.Locks) > 0 {
			out.Println()
			out.Println("[builder_locks]")
			out.Do(writeBuilderLockTable(out, diagnosis.BuilderPlacement.Locks))
		}
		if len(diagnosis.BuilderPlacement.Nodes) > 0 {
			out.Println()
			out.Println("[builder_nodes]")
			out.Do(writeBuilderNodeInspectionTable(out, diagnosis.BuilderPlacement.Nodes))
		}
	})
}

func (c *CLI) tryLoadOperationDiagnosis(client *Client, op model.Operation) (*model.OperationDiagnosis, error) {
	switch strings.TrimSpace(op.Status) {
	case model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent, model.OperationStatusFailed:
		return client.TryGetOperationDiagnosis(op.ID)
	default:
		return nil, nil
	}
}

func resolveOperationListLimit(requested int, showAll bool, jsonOutput bool) int {
	if showAll {
		return 0
	}
	if requested > 0 {
		return requested
	}
	if jsonOutput {
		return 0
	}
	return 20
}

func sortOperationsNewestFirst(operations []model.Operation) {
	sort.Slice(operations, func(i, j int) bool {
		if operations[i].CreatedAt.Equal(operations[j].CreatedAt) {
			return operations[i].ID < operations[j].ID
		}
		return operations[i].CreatedAt.After(operations[j].CreatedAt)
	})
}

func formatOperationDiagnosisBlockedBy(blockers []model.OperationDiagnosisBlocker) string {
	if len(blockers) == 0 {
		return ""
	}
	parts := make([]string, 0, len(blockers))
	for _, blocker := range blockers {
		label := strings.TrimSpace(blocker.OperationID)
		if status := strings.TrimSpace(blocker.Status); status != "" {
			label += " " + status
		}
		if opType := strings.TrimSpace(blocker.Type); opType != "" {
			label += " " + opType
		}
		if appName := strings.TrimSpace(blocker.AppName); appName != "" {
			label += " " + appName
		}
		if service := strings.TrimSpace(blocker.Service); service != "" {
			label += " (" + service + ")"
		}
		parts = append(parts, label)
	}
	return strings.Join(parts, "; ")
}

func writeOperationControllerLane(w io.Writer, lane model.OperationControllerLane) error {
	return writeOut(w, func(out *errWriter) {
		pairs := []string{"lane", strings.TrimSpace(lane.Lane)}
		appendIf(&pairs, lane.QueuePosition > 0, "queue_position", formatInt(lane.QueuePosition))
		if lane.EstimatedSecondsRemaining != nil {
			pairs = append(pairs, "estimated_remaining", formatDurationSeconds(*lane.EstimatedSecondsRemaining))
		}
		if lane.MedianCompletedSeconds != nil {
			pairs = append(pairs, "median_completed", formatDurationSeconds(*lane.MedianCompletedSeconds))
		}
		appendIf(&pairs, lane.SampleSize > 0, "sample_size", formatInt(lane.SampleSize))
		out.KVs(pairs...)
		if len(lane.Active) == 0 {
			return
		}
		out.Println()
		out.Do(writeTabTable(out,
			"OPERATION\tTYPE\tSTATUS\tAPP\tSERVICE\tELAPSED\tEST_REMAINING", func(tw *errWriter) {
				for _, occupant := range lane.Active {
					remaining := "-"
					if occupant.EstimatedSecondsRemaining != nil {
						remaining = formatDurationSeconds(*occupant.EstimatedSecondsRemaining)
					}
					tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
						strings.TrimSpace(occupant.OperationID),
						strings.TrimSpace(occupant.Type),
						strings.TrimSpace(occupant.Status),
						firstNonEmpty(strings.TrimSpace(occupant.AppName), strings.TrimSpace(occupant.AppID), "-"),
						firstNonEmpty(strings.TrimSpace(occupant.Service), "-"),
						formatDurationSeconds(int(occupant.ElapsedSeconds)),
						remaining)
				}
			}))
	})
}

func formatOperationTimingSegments(segments []model.OperationControllerTimingSegment) string {
	if len(segments) == 0 {
		return ""
	}
	parts := make([]string, 0, len(segments))
	for _, segment := range segments {
		name := strings.TrimSpace(segment.Name)
		if name == "" {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%dms", name, segment.DurationMilliseconds))
	}
	return strings.Join(parts, ",")
}

func formatDurationSeconds(seconds int) string {
	if seconds < 0 {
		seconds = 0
	}
	if seconds < 60 {
		return fmt.Sprintf("%ds", seconds)
	}
	minutes := seconds / 60
	remainingSeconds := seconds % 60
	if minutes < 60 {
		if remainingSeconds == 0 {
			return fmt.Sprintf("%dm", minutes)
		}
		return fmt.Sprintf("%dm%02ds", minutes, remainingSeconds)
	}
	hours := minutes / 60
	remainingMinutes := minutes % 60
	if remainingMinutes == 0 {
		return fmt.Sprintf("%dh", hours)
	}
	return fmt.Sprintf("%dh%02dm", hours, remainingMinutes)
}

func formatBuilderResourceSnapshot(value model.BuilderResourceSnapshot) string {
	parts := []string{}
	appendIf(&parts, value.CPUMilli != 0, fmt.Sprintf("%dm CPU", value.CPUMilli))
	appendIf(&parts, value.MemoryBytes != 0, fmt.Sprintf("%s RAM", formatBytes(value.MemoryBytes)))
	appendIf(&parts, value.EphemeralBytes != 0, fmt.Sprintf("%s eph", formatBytes(value.EphemeralBytes)))
	return strings.Join(parts, ", ")
}

func formatStringMapInline(values map[string]string) string {
	if len(values) == 0 {
		return ""
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", key, values[key]))
	}
	return strings.Join(parts, ",")
}

func writeBuilderReservationTable(w io.Writer, reservations []model.BuilderPlacementReservationInspection) error {
	sorted := append([]model.BuilderPlacementReservationInspection(nil), reservations...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].NodeName != sorted[j].NodeName {
			return sorted[i].NodeName < sorted[j].NodeName
		}
		return sorted[i].Name < sorted[j].Name
	})
	return writeTabTable(w,
		"NAME\tNODE\tRENEWED\tEXPIRES\tDEMAND", func(tw *errWriter) {
			for _, reservation := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\n",
					strings.TrimSpace(reservation.Name),
					firstNonEmpty(strings.TrimSpace(reservation.NodeName), "-"),
					firstNonEmpty(formatOptionalTimePtr(reservation.RenewedAt), "-"),
					firstNonEmpty(formatOptionalTimePtr(reservation.ExpiresAt), "-"),
					firstNonEmpty(formatBuilderResourceSnapshot(reservation.Demand), "-"))
			}
		})
}

func writeBuilderLockTable(w io.Writer, locks []model.BuilderPlacementLockInspection) error {
	sorted := append([]model.BuilderPlacementLockInspection(nil), locks...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].NodeName != sorted[j].NodeName {
			return sorted[i].NodeName < sorted[j].NodeName
		}
		return sorted[i].Name < sorted[j].Name
	})
	return writeTabTable(w,
		"NAME\tNODE\tHOLDER\tRENEWED\tEXPIRES", func(tw *errWriter) {
			for _, lock := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\n",
					strings.TrimSpace(lock.Name),
					firstNonEmpty(strings.TrimSpace(lock.NodeName), "-"),
					firstNonEmpty(strings.TrimSpace(lock.HolderIdentity), "-"),
					firstNonEmpty(formatOptionalTimePtr(lock.RenewedAt), "-"),
					firstNonEmpty(formatOptionalTimePtr(lock.ExpiresAt), "-"))
			}
		})
}

func writeBuilderNodeInspectionTable(w io.Writer, nodes []model.BuilderPlacementNodeInspection) error {
	return writeTabTable(w,
		"RANK\tNODE\tHOST\tELIGIBLE\tREADY\tDISK\tMODE\tAVAILABLE\tREMAINING\tREASONS", func(tw *errWriter) {
			for _, node := range nodes {
				rank := ""
				if node.Rank > 0 {
					rank = formatInt(node.Rank)
				}
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					rank,
					strings.TrimSpace(node.NodeName),
					firstNonEmpty(strings.TrimSpace(node.Hostname), "-"),
					builderBoolLabel(node.Eligible),
					builderBoolLabel(node.Ready),
					builderDiskPressureLabel(node.DiskPressure),
					firstNonEmpty(strings.TrimSpace(node.NodeMode), "-"),
					firstNonEmpty(formatBuilderResourceSnapshot(node.Available), "-"),
					firstNonEmpty(formatBuilderResourceSnapshot(node.Remaining), "-"),
					firstNonEmpty(strings.Join(node.Reasons, "; "), "-"))
			}
		})
}

func builderBoolLabel(value bool) string {
	if value {
		return "yes"
	}
	return "no"
}

func builderDiskPressureLabel(value bool) string {
	if value {
		return "pressure"
	}
	return "ok"
}
