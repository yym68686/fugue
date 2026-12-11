package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
)

func (c *CLI) newAdminImageCacheCommand() *cobra.Command {
	return newGroupCmd("image-cache",
		"Inspect and plan node-local image-cache cleanup", nil, c.newAdminImageCacheInventoryCommand(),
		c.newAdminImageCachePrunePlanCommand(),
		c.newAdminImageCachePruneCommand())
}

type adminImageCacheNodeFilter struct {
	NodeID          string
	ClusterNodeName string
	RuntimeID       string
	Details         bool
}

func (c *CLI) newAdminImageCacheInventoryCommand() *cobra.Command {
	opts := adminImageCacheNodeFilter{}
	cmd := &cobra.Command{
		Use:   "inventory",
		Short: "List latest reported node-local image-cache inventories",
		Args:  cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			nodes, manifests, err := client.ListImageCacheInventory(opts.NodeID, opts.ClusterNodeName, opts.RuntimeID, !opts.Details)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"nodes": nodes, "manifests": manifests})
			}
			if err := writeImageCacheInventoryTable(c.stdout, nodes); err != nil {
				return err
			}
			if len(manifests) == 0 || (opts.NodeID == "" && opts.ClusterNodeName == "" && opts.RuntimeID == "") {
				return nil
			}
			if _, err := fmt.Fprintln(c.stdout, "\n[manifests]"); err != nil {
				return err
			}
			return writeImageCacheManifestTable(c.stdout, manifests)
		}),
	}
	addImageCacheNodeFilterFlags(cmd, &opts)
	return cmd
}

func (c *CLI) newAdminImageCachePrunePlanCommand() *cobra.Command {
	opts := struct {
		adminImageCacheNodeFilter
		Mode    string
		Persist bool
	}{}
	cmd := &cobra.Command{
		Use:   "prune-plan",
		Short: "Compute an image-cache orphan prune plan without executing it",
		Long: strings.TrimSpace(`
Compute an image-cache orphan prune plan without executing node-local deletion.

Modes:
  observe  recomputes explainability only; no node-updater task is created.
  dry-run  computes the delete set that a node-updater dry-run task would verify.
  delete   computes the delete set using delete-mode safety gates; use prune
           --allow-delete to actually create a node-updater task.

The plan includes protected manifest skip details and unreferenced blob
candidates so operators can explain why large manifests are kept or whether a
blob-only GC pass is available.
`),
		Args: cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			plan, err := client.GetImageCachePrunePlan(opts.NodeID, opts.ClusterNodeName, opts.RuntimeID, opts.Mode, opts.Persist, !opts.Details)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"plan": plan}, func() error { return writeImageCachePrunePlan(c.stdout, plan) })
		}),
	}
	addImageCacheNodeFilterFlags(cmd, &opts.adminImageCacheNodeFilter)
	cmd.Flags().StringVar(&opts.Mode, "mode", "observe", "Plan mode: observe (explain only), dry-run (verify only), or delete (delete-mode safety gates)")
	cmd.Flags().BoolVar(&opts.Persist, "persist", false, "Persist the computed observe plan")
	return cmd
}

func (c *CLI) newAdminImageCachePruneCommand() *cobra.Command {
	opts := struct {
		adminImageCacheNodeFilter
		DryRun         bool
		AllowDelete    bool
		MaxDeleteBytes int64
	}{DryRun: true}
	cmd := &cobra.Command{
		Use:   "prune",
		Short: "Create a node-updater task for an image-cache prune plan",
		Long: strings.TrimSpace(`
Create a node-updater image-cache prune task for one selected node.

By default this creates a dry-run task that only asks the node to verify the
current plan. Passing --allow-delete switches the task to delete mode, still
bounded by the control-plane plan, node-local safety checks, and the per-node
max-delete budget. Blob-only garbage collection is allowed when the plan has
unreferenced blob candidates even if there are no manifest candidates.
`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.NodeID == "" && opts.ClusterNodeName == "" && opts.RuntimeID == "" {
				return fmt.Errorf("--node, --node-id, or --runtime is required")
			}
			mode := model.ImageCachePruneModeDryRun
			if opts.AllowDelete {
				mode = model.ImageCachePruneModeDelete
			}
			dryRun := true
			if opts.AllowDelete {
				dryRun = false
			}
			if flagChanged(cmd, "dry-run") {
				dryRun = opts.DryRun
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			plan, task, err := client.CreateImageCachePrunePlanTask(createImageCachePrunePlanTaskRequest{
				Summary:         !opts.Details,
				NodeID:          opts.NodeID,
				ClusterNodeName: opts.ClusterNodeName,
				RuntimeID:       opts.RuntimeID,
				Mode:            mode,
				AllowDelete:     opts.AllowDelete,
				MaxDeleteBytes:  opts.MaxDeleteBytes,
				DryRun:          &dryRun,
			})
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"plan": plan, "task": task})
			}
			if err := writeImageCachePrunePlan(c.stdout, plan); err != nil {
				return err
			}
			if strings.TrimSpace(task.ID) == "" {
				return nil
			}
			if _, err := fmt.Fprintln(c.stdout, "\n[task]"); err != nil {
				return err
			}
			return writeNodeUpdateTask(c.stdout, task)
		},
	}
	addImageCacheNodeFilterFlags(cmd, &opts.adminImageCacheNodeFilter)
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", true, "Create a non-mutating dry-run prune task")
	cmd.Flags().BoolVar(&opts.AllowDelete, "allow-delete", false, "Allow delete-mode prune task creation")
	cmd.Flags().Int64Var(&opts.MaxDeleteBytes, "max-delete-bytes", 0, "Override per-node prune byte budget")
	return cmd
}

func addImageCacheNodeFilterFlags(cmd *cobra.Command, opts *adminImageCacheNodeFilter) {
	cmd.Flags().BoolVar(&opts.Details, "details", false, "Include large manifest/blob detail arrays (default is a compact summary)")
	cmd.Flags().StringVar(&opts.ClusterNodeName, "node", "", "Filter by cluster node name")
	cmd.Flags().StringVar(&opts.ClusterNodeName, "cluster-node", "", "Filter by cluster node name")
	cmd.Flags().StringVar(&opts.NodeID, "node-id", "", "Filter by machine/node ID")
	cmd.Flags().StringVar(&opts.RuntimeID, "runtime", "", "Filter by runtime ID")
}

func writeImageCacheInventoryTable(w io.Writer, nodes []model.ImageCacheNodeInventory) error {
	sorted := append([]model.ImageCacheNodeInventory(nil), nodes...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].ClusterNodeName != sorted[j].ClusterNodeName {
			return sorted[i].ClusterNodeName < sorted[j].ClusterNodeName
		}
		return sorted[i].NodeID < sorted[j].NodeID
	})
	return writeTabTable(w,
		"NODE\tRUNTIME\tMANIFESTS\tCACHE\tFREE\tUSED%\tPINS\tOBSERVED\tENDPOINT\tSTATUS", func(tw *errWriter) {
			for _, node := range sorted {
				tw.Printf("%s\t%s\t%d\t%s\t%s\t%.1f\t%d\t%s\t%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(node.ClusterNodeName), strings.TrimSpace(node.NodeID), "-"),
					firstNonEmpty(strings.TrimSpace(node.RuntimeID), "-"),
					node.ManifestCount,
					formatBytes(node.CacheBytes),
					formatBytes(node.FilesystemFreeBytes),
					node.FilesystemUsedPercent,
					node.PinCount,
					formatTime(node.ObservedAt),
					firstNonEmpty(strings.TrimSpace(node.CacheEndpoint), "-"),
					firstNonEmpty(strings.TrimSpace(node.Status), "-"))
			}
		})
}

func writeImageCacheManifestTable(w io.Writer, manifests []model.ImageCacheManifest) error {
	sorted := append([]model.ImageCacheManifest(nil), manifests...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Repo != sorted[j].Repo {
			return sorted[i].Repo < sorted[j].Repo
		}
		return sorted[i].Target < sorted[j].Target
	})
	return writeTabTable(w,
		"REPO\tTARGET\tDIGEST\tBYTES\tPINNED\tLAST_SEEN", func(tw *errWriter) {
			for _, manifest := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%t\t%s\n",
					firstNonEmpty(strings.TrimSpace(manifest.Repo), "-"),
					firstNonEmpty(strings.TrimSpace(manifest.Target), "-"),
					firstNonEmpty(shortDigest(manifest.Digest), "-"),
					formatBytes(firstNonZeroCLIInt64(manifest.TotalBlobBytes, manifest.ManifestSizeBytes)),
					manifest.PinnedLocally,
					formatTime(manifest.LastSeenAt))
			}
		})
}

func writeImageCachePrunePlan(w io.Writer, plan model.ImageCachePrunePlan) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeKVs(out, "plan", firstNonEmpty(strings.TrimSpace(plan.ID), "-"), "mode", firstNonEmpty(strings.TrimSpace(plan.Mode), "-"), "node", firstNonEmpty(strings.TrimSpace(plan.ClusterNodeName), strings.TrimSpace(plan.NodeID), "-"), "status", firstNonEmpty(strings.TrimSpace(plan.Status), "-"), "candidate_manifests", formatInt(plan.CandidateManifestCount), "candidate_blobs", formatInt(plan.CandidateBlobCount), "candidate_blob_bytes", formatBytes(plan.CandidateBlobBytes), "protected_manifests", formatInt(plan.ProtectedManifestCount), "protected_blobs", formatInt(plan.ProtectedBlobCount), "planned_delete_bytes", formatBytes(plan.PlannedDeleteBytes), "max_delete_bytes", formatBytes(plan.MaxDeleteBytes), "min_manifest_age", firstNonEmpty(strings.TrimSpace(plan.MinManifestAge), "-"), "node_pressure", fmt.Sprintf("%t", plan.NodePressure), "budget_exhausted", fmt.Sprintf("%t", plan.BudgetExhausted), "protection_summary", formatImageCacheSummary(plan.ProtectionSummary), "candidate_summary", formatImageCacheSummary(plan.CandidateSummary), "created_at", formatTime(plan.CreatedAt), "error", firstNonEmpty(strings.TrimSpace(plan.Error), "-")))
		if len(plan.Candidates) > 0 {
			out.Println("\n[candidates]")
			out.Do(writeImageCachePruneCandidateTable(out, plan.Candidates))
		}
		if len(plan.SkippedManifests) > 0 {
			out.Println("\n[protected_manifests]")
			out.Do(writeImageCachePruneCandidateTable(out, plan.SkippedManifests))
		}
		if len(plan.UnreferencedBlobs) > 0 {
			out.Println("\n[unreferenced_blobs]")
			out.Do(writeImageCacheBlobCandidateTable(out, plan.UnreferencedBlobs))
		}
	})
}

func writeImageCachePruneCandidateTable(w io.Writer, candidates []model.ImageCachePruneCandidate) error {
	return writeTabTable(w,
		"NODE\tREPO\tTARGET\tDIGEST\tREASON\tPROTECTED\tSKIP\tDETAILS\tMATCHES\tBYTES\tBLOBS\tLAST_SEEN", func(tw *errWriter) {
			for _, candidate := range candidates {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%t\t%s\t%s\t%s\t%s\t%d/%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(candidate.NodeName), "-"),
					firstNonEmpty(strings.TrimSpace(candidate.Repo), "-"),
					firstNonEmpty(strings.TrimSpace(candidate.Target), "-"),
					firstNonEmpty(shortDigest(candidate.Digest), "-"),
					firstNonEmpty(strings.TrimSpace(candidate.Reason), "-"),
					candidate.Protected,
					firstNonEmpty(strings.TrimSpace(candidate.SkipReason), "-"),
					formatImageCacheSkipDetails(candidate.SkipDetails),
					formatImageCacheCandidateMatches(candidate),
					formatBytes(candidate.PlannedDeleteBytes),
					candidate.ReferencedBlobCount,
					formatBytes(candidate.ReferencedBlobBytes),
					firstNonEmpty(strings.TrimSpace(candidate.LastSeenAt), "-"))
			}
		})
}

func writeImageCacheBlobCandidateTable(w io.Writer, candidates []model.ImageCachePruneBlobCandidate) error {
	return writeTabTable(w,
		"NODE\tDIGEST\tREASON\tBYTES\tLAST_SEEN", func(tw *errWriter) {
			for _, candidate := range candidates {
				tw.Printf("%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(strings.TrimSpace(candidate.NodeName), "-"),
					firstNonEmpty(shortDigest(candidate.Digest), "-"),
					firstNonEmpty(strings.TrimSpace(candidate.Reason), "-"),
					formatBytes(firstNonZeroCLIInt64(candidate.PlannedDeleteBytes, candidate.SizeBytes)),
					firstNonEmpty(strings.TrimSpace(candidate.LastSeenAt), "-"))
			}
		})
}

func formatImageCacheSkipDetails(details []string) string {
	if len(details) == 0 {
		return "-"
	}
	return strings.Join(details, ";")
}

func formatImageCacheCandidateMatches(candidate model.ImageCachePruneCandidate) string {
	parts := []string{}
	appendIDs := func(label string, values []string) {
		if len(values) == 0 {
			return
		}
		parts = append(parts, label+"="+strings.Join(values, ","))
	}
	appendIDs("images", candidate.MatchedImageIDs)
	appendIDs("pins", candidate.MatchedPinIDs)
	appendIDs("tasks", candidate.MatchedTaskIDs)
	appendIDs("workloads", candidate.MatchedWorkloadRefs)
	appendIDs("replicas", candidate.MatchedReplicaIDs)
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ";")
}

func formatImageCacheSummary(summary map[string]int) string {
	if len(summary) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(summary))
	for key := range summary {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", key, summary[key]))
	}
	return strings.Join(parts, ",")
}

func firstNonZeroCLIInt64(values ...int64) int64 {
	for _, value := range values {
		if value != 0 {
			return value
		}
	}
	return 0
}

func shortDigest(digest string) string {
	digest = strings.TrimSpace(digest)
	if len(digest) <= 19 {
		return digest
	}
	if strings.HasPrefix(digest, "sha256:") {
		return digest[:19]
	}
	return digest[:12]
}
