package cli

import (
	"fmt"
	"fugue/internal/model"
	"fugue/internal/storagerecovery"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
)

func (c *CLI) newAdminNodeUpdaterCommand() *cobra.Command {
	return newGroupCmd("node-updater",
		"Inspect host node updaters and maintenance tasks", []string{"node-updaters"},
		c.newAdminNodeUpdaterListCommand(),
		c.newAdminNodeUpdaterHealthCommand(),
		c.newAdminNodeUpdaterTaskCommand(),
		c.newAdminNodeUpdaterRepairHistoryCommand(),
		c.newAdminNodeUpdaterRolloutCommand())
}

func (c *CLI) newAdminNodeUpdaterRolloutCommand() *cobra.Command {
	return newGroupCmd("rollout",
		"Inspect and control node-updater generation rollout", nil, c.newAdminNodeUpdaterRolloutStatusCommand(),
		c.newAdminNodeUpdaterRolloutPauseCommand(),
		c.newAdminNodeUpdaterRolloutResumeCommand())
}

func (c *CLI) newAdminNodeUpdaterRolloutStatusCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show node-updater rollout status",
		Args:  cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			updaters, err := client.ListNodeUpdaters()
			if err != nil {
				return err
			}
			gate, err := client.GetGatePolicy("node_updater.generation_rollout")
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"target_generation": model.NodeUpdaterCurrentVersion, "gate": gate, "node_updaters": updaters}, func() error {
				return writeNodeUpdaterRolloutStatus(c.stdout, gate, updaters)
			})
		}),
	}
}

func (c *CLI) newAdminNodeUpdaterRolloutPauseCommand() *cobra.Command {
	opts := struct{ Reason string }{}
	cmd := &cobra.Command{
		Use:   "pause",
		Short: "Pause node-updater generation rollout",
		Args:  cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.PromoteGatePolicy("node_updater.generation_rollout", model.GatePolicyPromoteRequest{Mode: model.GatePolicyModeDisabled, Reason: firstNonEmpty(opts.Reason, "pause node-updater rollout")})
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeGatePolicy(c.stdout, response.Policy) })
		}),
	}
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Pause reason")
	return cmd
}

func (c *CLI) newAdminNodeUpdaterRolloutResumeCommand() *cobra.Command {
	opts := struct {
		Reason string
		Canary []string
	}{}
	cmd := &cobra.Command{
		Use:   "resume",
		Short: "Resume node-updater generation rollout in canary mode",
		Args:  cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			canary := opts.Canary
			if len(canary) == 0 {
				canary = []string{"single-node"}
			}
			response, err := client.PromoteGatePolicy("node_updater.generation_rollout", model.GatePolicyPromoteRequest{Mode: model.GatePolicyModeCanary, Reason: firstNonEmpty(opts.Reason, "resume node-updater rollout canary"), CanaryScopes: canary})
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeGatePolicy(c.stdout, response.Policy) })
		}),
	}
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Resume reason")
	cmd.Flags().StringArrayVar(&opts.Canary, "canary-scope", nil, "Canary failure-domain scope (repeatable)")
	return cmd
}

func (c *CLI) newAdminNodeUpdaterListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List registered host node updaters", []string{"list"}, cobra.NoArgs, (*Client).ListNodeUpdaters, "node_updaters", writeNodeUpdaterTable)
}

func (c *CLI) newAdminNodeUpdaterTaskCommand() *cobra.Command {
	return newGroupCmd("task",
		"Inspect and enqueue host maintenance tasks", []string{"tasks"},
		c.newAdminNodeUpdaterTaskListCommand(),
		c.newAdminNodeUpdaterTaskShowCommand(),
		c.newAdminNodeUpdaterTaskCreateCommand())
}

func (c *CLI) newAdminNodeUpdaterRepairHistoryCommand() *cobra.Command {
	opts := struct {
		NodeUpdaterID string
		Status        string
	}{}
	cmd := &cobra.Command{
		Use:   "repair-history",
		Short: "Show node-local autonomy and repair task history",
		Args:  cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			tasks, err := client.ListNodeUpdateTasks(opts.NodeUpdaterID, opts.Status)
			if err != nil {
				return err
			}
			filtered := make([]model.NodeUpdateTask, 0, len(tasks))
			for _, task := range tasks {
				if nodeUpdateTaskIsRepairHistory(task) {
					filtered = append(filtered, task)
				}
			}
			return c.renderJSONOr(map[string]any{"tasks": filtered}, func() error { return writeNodeUpdateTaskTable(c.stdout, filtered) })
		}),
	}
	cmd.Flags().StringVar(&opts.NodeUpdaterID, "node-updater", "", "Filter by node updater ID")
	cmd.Flags().StringVar(&opts.Status, "status", "", "Filter by task status")
	return cmd
}

func (c *CLI) newAdminNodeUpdaterHealthCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "health", Short: "Inspect node deep health and quarantine state"}
	list := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List latest node deep health reports",
		Args:    cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			results, err := client.ListNodeDeepHealthResults()
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"results": results}, func() error { return writeNodeDeepHealthTable(c.stdout, results) })
		}),
	}
	show := &cobra.Command{
		Use:   "show <node-updater-id>",
		Short: "Show one node deep health report",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			result, err := doOpenAPI[model.NodeDeepHealthResult](client, opGetNodeDeepHealth, nil, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"result": result}, func() error { return writeNodeDeepHealth(c.stdout, result) })
		}),
	}
	cmd.AddCommand(list, show)
	return cmd
}

func (c *CLI) newAdminNodeUpdaterTaskListCommand() *cobra.Command {
	opts := struct {
		NodeUpdaterID string
		Status        string
		Limit         int
		Details       bool
	}{}
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List host maintenance tasks",
		Args:    cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			tasks, err := client.ListNodeUpdateTasksWithOptions(opts.NodeUpdaterID, opts.Status, "", opts.Limit, opts.Details)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"tasks": tasks}, func() error { return writeNodeUpdateTaskTable(c.stdout, tasks) })
		}),
	}
	cmd.Flags().StringVar(&opts.NodeUpdaterID, "node-updater", "", "Filter by node updater ID")
	cmd.Flags().StringVar(&opts.NodeUpdaterID, "node-updater-id", "", "Filter by node updater ID")
	cmd.Flags().IntVar(&opts.Limit, "limit", 100, "Maximum newest tasks (1-1000)")
	cmd.Flags().BoolVar(&opts.Details, "details", false, "Include large task payloads and logs")
	cmd.Flags().StringVar(&opts.Status, "status", "", "Filter by task status")
	_ = cmd.Flags().MarkHidden("node-updater-id")
	return cmd
}

func (c *CLI) newAdminNodeUpdaterTaskShowCommand() *cobra.Command {
	return &cobra.Command{Use: "show <task-id>", Short: "Read one exact maintenance task without downloading task history", Args: cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			tasks, err := client.ListNodeUpdateTasksWithOptions("", "", args[0], 1, true)
			if err != nil {
				return err
			}
			if len(tasks) != 1 || tasks[0].ID != args[0] {
				return fmt.Errorf("task %s not found or exact task lookup unsupported by server", args[0])
			}
			return c.renderJSONOr(map[string]any{"task": tasks[0]}, func() error { return writeNodeUpdateTask(c.stdout, tasks[0]) })
		})}
}

func (c *CLI) newAdminNodeUpdaterTaskCreateCommand() *cobra.Command {
	opts := struct {
		NodeUpdaterID          string
		ClusterNodeName        string
		RuntimeRef             string
		Type                   string
		Payload                []string
		DryRun                 bool
		AllowDelete            bool
		AllowRestart           bool
		ExpectedLVCount        int
		ExpectedPVCount        int
		ExpectedImageSizeBytes int64
	}{}
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Enqueue a host maintenance task",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			taskType := normalizeNodeUpdateTaskType(opts.Type)
			if taskType == "" {
				return fmt.Errorf("--type must be one of %s", strings.Join(nodeUpdateTaskTypes(), ", "))
			}
			if strings.TrimSpace(opts.NodeUpdaterID) == "" && strings.TrimSpace(opts.ClusterNodeName) == "" && strings.TrimSpace(opts.RuntimeRef) == "" {
				return fmt.Errorf("one of --node-updater, --cluster-node, or --runtime is required")
			}
			payload, err := parseEnvAssignments(opts.Payload)
			if err != nil {
				return err
			}
			if payload == nil && (flagChanged(cmd, "dry-run") ||
				flagChanged(cmd, "allow-delete") ||
				flagChanged(cmd, "allow-restart") ||
				flagChanged(cmd, "expected-lv-count") ||
				flagChanged(cmd, "expected-bound-pv-count") ||
				flagChanged(cmd, "expected-image-size-bytes")) {
				payload = make(map[string]string)
			}
			if flagChanged(cmd, "dry-run") {
				payload["dry_run"] = fmt.Sprintf("%t", opts.DryRun)
			}
			if flagChanged(cmd, "allow-delete") {
				payload["allow_delete"] = fmt.Sprintf("%t", opts.AllowDelete)
			}
			if flagChanged(cmd, "allow-restart") {
				payload["allow_restart"] = fmt.Sprintf("%t", opts.AllowRestart)
			}
			if flagChanged(cmd, "expected-lv-count") {
				payload["expected_lv_count"] = fmt.Sprintf("%d", opts.ExpectedLVCount)
			}
			if flagChanged(cmd, "expected-bound-pv-count") {
				payload["expected_bound_pv_count"] = fmt.Sprintf("%d", opts.ExpectedPVCount)
			}
			if flagChanged(cmd, "expected-image-size-bytes") {
				payload["expected_image_size_bytes"] = fmt.Sprintf("%d", opts.ExpectedImageSizeBytes)
			}
			if taskType == model.NodeUpdateTaskTypeDecommissionLocalPV && (flagChanged(cmd, "dry-run") || flagChanged(cmd, "allow-delete")) {
				payload["allow_localpv_decommission"] = "true"
				if flagChanged(cmd, "allow-delete") && opts.AllowDelete && !flagChanged(cmd, "dry-run") {
					payload["dry_run"] = "false"
				}
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			runtimeID := strings.TrimSpace(opts.RuntimeRef)
			if runtimeID != "" {
				runtimeObj, err := c.resolveNamedRuntime(client, runtimeID)
				if err != nil {
					return err
				}
				runtimeID = runtimeObj.ID
			}
			task, err := client.CreateNodeUpdateTask(nodeUpdateTaskCreateRequest{
				NodeUpdaterID:   strings.TrimSpace(opts.NodeUpdaterID),
				ClusterNodeName: strings.TrimSpace(opts.ClusterNodeName),
				RuntimeID:       runtimeID,
				Type:            taskType,
				Payload:         payload,
			})
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"task": task}, func() error { return writeNodeUpdateTask(c.stdout, task) })
		},
	}
	cmd.Flags().StringVar(&opts.NodeUpdaterID, "node-updater", "", "Target node updater ID")
	cmd.Flags().StringVar(&opts.NodeUpdaterID, "node-updater-id", "", "Target node updater ID")
	cmd.Flags().StringVar(&opts.ClusterNodeName, "cluster-node", "", "Target cluster node name")
	cmd.Flags().StringVar(&opts.RuntimeRef, "runtime", "", "Target runtime name or ID")
	cmd.Flags().StringVar(&opts.Type, "type", "", "Task type")
	cmd.Flags().StringArrayVar(&opts.Payload, "payload", nil, "Task payload as KEY=VALUE (repeatable)")
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", true, "Set dry_run task payload")
	cmd.Flags().BoolVar(&opts.AllowDelete, "allow-delete", false, "Set allow_delete task payload")
	cmd.Flags().BoolVar(&opts.AllowRestart, "allow-restart", false, "Authorize a guarded service restart when the task requires one")
	cmd.Flags().IntVar(&opts.ExpectedLVCount, "expected-lv-count", 0, "Expected LocalPV LV count for decommission preflight")
	cmd.Flags().IntVar(&opts.ExpectedPVCount, "expected-bound-pv-count", 0, "Expected bound LocalPV PV count for decommission preflight")
	cmd.Flags().Int64Var(&opts.ExpectedImageSizeBytes, "expected-image-size-bytes", 0, "Expected LocalPV backing file size in bytes")
	_ = cmd.Flags().MarkHidden("node-updater-id")
	return cmd
}

func nodeUpdateTaskTypes() []string {
	return []string{
		model.NodeUpdateTaskTypeRefreshJoinConfig,
		model.NodeUpdateTaskTypeUpgradeK3SAgent,
		model.NodeUpdateTaskTypeUpgradeUpdater,
		model.NodeUpdateTaskTypeRestartK3SAgent,
		model.NodeUpdateTaskTypeDiagnoseNode,
		model.NodeUpdateTaskTypeInstallNFSClient,
		model.NodeUpdateTaskTypePrepullSystemImages,
		model.NodeUpdateTaskTypePrepullAppImages,
		model.NodeUpdateTaskTypeReplicateAppImage,
		model.NodeUpdateTaskTypeVerifyImageCache,
		model.NodeUpdateTaskTypePruneImageCache,
		model.NodeUpdateTaskTypeReportImageCache,
		model.NodeUpdateTaskTypeReportLocalPV,
		model.NodeUpdateTaskTypeDecommissionLocalPV, storagerecovery.ExpandPoolTask,
		model.NodeUpdateTaskTypeVerifySystemdEscape,
		model.NodeUpdateTaskTypeRepairManagedIPTables,
		model.NodeUpdateTaskTypeRefreshDesiredState,
		model.NodeUpdateTaskTypeReloadLKGBundle,
		model.NodeUpdateTaskTypeRestartStatelessNodeService,
		model.NodeUpdateTaskTypeRunDeepHealth,
		model.NodeUpdateTaskTypeReconcileHostZRAM,
		model.NodeUpdateTaskTypeReconcileHostJournaldPolicy,
		model.NodeUpdateTaskTypeReconcileRootStorage,
	}
}

func normalizeNodeUpdateTaskType(raw string) string {
	raw = strings.TrimSpace(strings.ToLower(raw))
	for _, candidate := range nodeUpdateTaskTypes() {
		if raw == candidate {
			return candidate
		}
	}
	return ""
}

func writeNodeUpdaterTable(w io.Writer, updaters []model.NodeUpdater) error {
	sorted := append([]model.NodeUpdater(nil), updaters...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].ClusterNodeName != sorted[j].ClusterNodeName {
			return sorted[i].ClusterNodeName < sorted[j].ClusterNodeName
		}
		return sorted[i].ID < sorted[j].ID
	})
	return writeTabTable(w,
		"UPDATER\tSTATUS\tNODE\tRUNTIME\tVERSION\tK3S\tDISCOVERY\tLAST_HEARTBEAT\tERROR", func(tw *errWriter) {
			for _, updater := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(updater.ID), "-"),
					firstNonEmpty(strings.TrimSpace(updater.Status), "-"),
					firstNonEmpty(strings.TrimSpace(updater.ClusterNodeName), "-"),
					firstNonEmpty(strings.TrimSpace(updater.RuntimeID), "-"),
					firstNonEmpty(strings.TrimSpace(updater.UpdaterVersion), "-"),
					firstNonEmpty(strings.TrimSpace(updater.K3SVersion), "-"),
					firstNonEmpty(strings.TrimSpace(updater.DiscoveryGeneration), "-"),
					formatOptionalTimePtr(updater.LastHeartbeatAt),
					firstNonEmpty(strings.TrimSpace(updater.LastError), "-"))
			}
		})
}

func writeNodeUpdaterRolloutStatus(w io.Writer, gate model.GatePolicy, updaters []model.NodeUpdater) error {
	return writeOut(w, func(out *errWriter) {
		current := 0
		outdated := 0
		missing := 0
		for _, updater := range updaters {
			switch strings.TrimSpace(updater.UpdaterVersion) {
			case model.NodeUpdaterCurrentVersion:
				current++
			case "":
				missing++
			default:
				outdated++
			}
		}
		out.KVs("target_generation", model.NodeUpdaterCurrentVersion, "gate_mode", firstNonEmpty(gate.Mode, "-"), "canary_scopes", stringsJoin(gate.CanaryFailureDomains), "total_nodes", fmt.Sprintf("%d", len(updaters)), "current", fmt.Sprintf("%d", current), "outdated", fmt.Sprintf("%d", outdated), "missing_version", fmt.Sprintf("%d", missing), "kill_switch", firstNonEmpty(gate.KillSwitchEnv, "-"))
		out.Println()
		out.Do(writeNodeUpdaterTable(out, updaters))
	})
}

func writeNodeDeepHealthTable(w io.Writer, results []model.NodeDeepHealthResult) error {
	sorted := append([]model.NodeDeepHealthResult(nil), results...)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].UpdatedAt.Equal(sorted[j].UpdatedAt) {
			return sorted[i].UpdatedAt.After(sorted[j].UpdatedAt)
		}
		return sorted[i].NodeUpdaterID < sorted[j].NodeUpdaterID
	})
	return writeTabTable(w,
		"UPDATER\tNODE\tSTATUS\tQUARANTINE\tREASON\tEXPIRES\tUPDATED", func(tw *errWriter) {
			for _, result := range sorted {
				expires := "-"
				if result.QuarantineExpiresAt != nil {
					expires = formatTime(*result.QuarantineExpiresAt)
				}
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(result.NodeUpdaterID), "-"),
					firstNonEmpty(strings.TrimSpace(result.ClusterNodeName), "-"),
					firstNonEmpty(strings.TrimSpace(result.OverallStatus), "-"),
					firstNonEmpty(strings.TrimSpace(result.QuarantineState), "-"),
					firstNonEmpty(strings.TrimSpace(result.QuarantineReason), "-"),
					expires,
					formatTime(result.UpdatedAt))
			}
		})
}

func writeNodeDeepHealth(w io.Writer, result model.NodeDeepHealthResult) error {
	return writeOut(w, func(out *errWriter) {
		expires := "-"
		if result.QuarantineExpiresAt != nil {
			expires = formatTime(*result.QuarantineExpiresAt)
		}
		out.KVs("node_updater", firstNonEmpty(strings.TrimSpace(result.NodeUpdaterID), "-"), "cluster_node", firstNonEmpty(strings.TrimSpace(result.ClusterNodeName), "-"), "runtime", firstNonEmpty(strings.TrimSpace(result.RuntimeID), "-"), "machine", firstNonEmpty(strings.TrimSpace(result.MachineID), "-"), "observed_only", fmt.Sprintf("%t", result.ObservedOnly), "overall_status", firstNonEmpty(strings.TrimSpace(result.OverallStatus), "-"), "quarantine_state", firstNonEmpty(strings.TrimSpace(result.QuarantineState), "-"), "quarantine_reason", firstNonEmpty(strings.TrimSpace(result.QuarantineReason), "-"), "quarantine_expires", expires, "reported_at", formatTime(result.ReportedAt), "updated_at", formatTime(result.UpdatedAt))
		if len(result.RecoveryConditions) > 0 {
			out.Println("\nRecovery conditions:")
			for _, condition := range result.RecoveryConditions {
				out.Printf("- %s\n", strings.TrimSpace(condition))
			}
		}
		if len(result.Checks) == 0 {
			return
		}
		out.Println("\nChecks:")
		out.Do(writeTabTable(out,
			"STATUS\tHARD\tCATEGORY\tCHECK\tOBSERVED\tMESSAGE", func(tw *errWriter) {
				for _, check := range result.Checks {
					tw.Printf("%s\t%t\t%s\t%s\t%s\t%s\n",
						firstNonEmpty(strings.TrimSpace(check.Status), "-"),
						check.HardFail,
						firstNonEmpty(strings.TrimSpace(check.Category), "-"),
						firstNonEmpty(strings.TrimSpace(check.Name), "-"),
						firstNonEmpty(strings.TrimSpace(check.Observed), "-"),
						firstNonEmpty(strings.TrimSpace(check.Message), "-"))
				}
			}))
	})
}

func writeNodeUpdateTaskTable(w io.Writer, tasks []model.NodeUpdateTask) error {
	sorted := append([]model.NodeUpdateTask(nil), tasks...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].CreatedAt.After(sorted[j].CreatedAt)
	})
	return writeTabTable(w,
		"TASK\tTYPE\tSTATUS\tUPDATER\tNODE\tRUNTIME\tUPDATED\tRESULT", func(tw *errWriter) {
			for _, task := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(task.ID), "-"),
					firstNonEmpty(strings.TrimSpace(task.Type), "-"),
					firstNonEmpty(strings.TrimSpace(task.Status), "-"),
					firstNonEmpty(strings.TrimSpace(task.NodeUpdaterID), "-"),
					firstNonEmpty(strings.TrimSpace(task.ClusterNodeName), "-"),
					firstNonEmpty(strings.TrimSpace(task.RuntimeID), "-"),
					formatTime(task.UpdatedAt),
					firstNonEmpty(strings.TrimSpace(task.ResultMessage), strings.TrimSpace(task.ErrorMessage), "-"))
			}
		})
}

func writeNodeUpdateTask(w io.Writer, task model.NodeUpdateTask) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("task", strings.TrimSpace(task.ID), "type", strings.TrimSpace(task.Type), "status", strings.TrimSpace(task.Status), "node_updater", firstNonEmpty(strings.TrimSpace(task.NodeUpdaterID), "-"), "cluster_node", firstNonEmpty(strings.TrimSpace(task.ClusterNodeName), "-"), "runtime", firstNonEmpty(strings.TrimSpace(task.RuntimeID), "-"), "created_at", formatTime(task.CreatedAt), "updated_at", formatTime(task.UpdatedAt), "result", firstNonEmpty(strings.TrimSpace(task.ResultMessage), "-"), "error", firstNonEmpty(strings.TrimSpace(task.ErrorMessage), "-"))
		if len(task.Payload) == 0 {
			return
		}
		out.Println("\n[payload]")
		out.Do(writeStringMap(out, task.Payload))
	})
}

func nodeUpdateTaskIsRepairHistory(task model.NodeUpdateTask) bool {
	switch strings.TrimSpace(task.Type) {
	case model.NodeUpdateTaskTypeRestartK3SAgent,
		model.NodeUpdateTaskTypeRepairManagedIPTables,
		model.NodeUpdateTaskTypeRefreshDesiredState,
		model.NodeUpdateTaskTypeReloadLKGBundle,
		model.NodeUpdateTaskTypeRestartStatelessNodeService,
		model.NodeUpdateTaskTypeRunDeepHealth,
		model.NodeUpdateTaskTypeReconcileHostZRAM,
		model.NodeUpdateTaskTypeReconcileHostJournaldPolicy:
		return true
	default:
		return false
	}
}
