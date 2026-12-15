package cli

import (
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"github.com/spf13/cobra"
	"io"
	"os"
	"sort"
	"strings"
	"time"
)

func (c *CLI) newAdminArtifactCommand() *cobra.Command {
	return newGroupCmd("artifact",
		"Inspect and release platform state artifacts", nil, c.newAdminArtifactCreateCommand(),
		c.newAdminArtifactListCommand(),
		c.newAdminArtifactShowCommand(),
		c.newAdminArtifactPlanCommand(),
		c.newAdminArtifactWaitCommand(),
		c.newAdminArtifactDiffCommand(),
		c.newAdminArtifactValidateCommand(),
		c.newAdminArtifactReleaseCommand(),
		c.newAdminArtifactVerifyLKGCommand(),
		c.newAdminArtifactRollbackCommand(),
		c.newAdminArtifactConsumersCommand(),
		c.newAdminArtifactLKGCommand())
}

func (c *CLI) newAdminArtifactCreateCommand() *cobra.Command {
	opts := struct {
		Kind               string
		Scope              string
		Generation         string
		File               string
		CompatibilityFloor string
	}{Scope: "global"}
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a platform artifact draft from a JSON content file",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.Kind) == "" || strings.TrimSpace(opts.File) == "" {
				return fmt.Errorf("--kind and --file are required")
			}
			raw, err := os.ReadFile(strings.TrimSpace(opts.File))
			if err != nil {
				return fmt.Errorf("read artifact content: %w", err)
			}
			var content map[string]any
			if err := json.Unmarshal(raw, &content); err != nil {
				return fmt.Errorf("decode artifact content JSON: %w", err)
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			artifact, err := client.CreatePlatformArtifact(model.PlatformArtifactCreateRequest{
				ArtifactKind:       opts.Kind,
				Scope:              model.PlatformArtifactScope{ScopeType: "global", Key: opts.Scope},
				Generation:         opts.Generation,
				Content:            content,
				CompatibilityFloor: opts.CompatibilityFloor,
			})
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"artifact": artifact}, func() error { return writePlatformArtifact(c.stdout, artifact) })
		},
	}
	cmd.Flags().StringVar(&opts.Kind, "kind", "", "Artifact kind")
	cmd.Flags().StringVar(&opts.Scope, "scope", opts.Scope, "Artifact scope key")
	cmd.Flags().StringVar(&opts.Generation, "generation", "", "Optional explicit generation")
	cmd.Flags().StringVar(&opts.File, "file", "", "JSON file containing artifact content")
	cmd.Flags().StringVar(&opts.CompatibilityFloor, "compatibility-floor", "", "Optional minimum consumer version")
	return cmd
}

func (c *CLI) newAdminArtifactListCommand() *cobra.Command {
	opts := struct {
		Kind         string
		Scope        string
		Status       string
		Limit        int
		MetadataOnly bool
	}{Limit: 100}
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List platform artifacts",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			artifacts, err := client.ListPlatformArtifacts(opts.Kind, opts.Scope, opts.Status, opts.Limit, opts.MetadataOnly || !c.wantsJSON())
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"artifacts": artifacts}, func() error { return writePlatformArtifactTable(c.stdout, artifacts) })
		}),
	}
	cmd.Flags().StringVar(&opts.Kind, "kind", "", "Artifact kind")
	cmd.Flags().StringVar(&opts.Scope, "scope", "", "Scope key")
	cmd.Flags().StringVar(&opts.Status, "status", "", "Artifact status")
	cmd.Flags().IntVar(&opts.Limit, "limit", opts.Limit, "Maximum artifacts")
	cmd.Flags().BoolVar(&opts.MetadataOnly, "metadata-only", false, "Omit artifact bodies from JSON (automatic for table output)")
	return cmd
}

func (c *CLI) newAdminArtifactShowCommand() *cobra.Command {
	return newClientOneArgCmd(c, "show <artifact-id-or-generation>", "Show platform artifact metadata", []string{"inspect"}, cobra.ExactArgs(1), false, (*Client).GetPlatformArtifact, "artifact", writePlatformArtifact)
}

func (c *CLI) newAdminArtifactDiffCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "diff <generation-a> <generation-b>",
		Short: "Compare two artifact generations without printing values",
		Args:  cobra.ExactArgs(2),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			left, err := client.GetPlatformArtifact(args[0])
			if err != nil {
				return err
			}
			right, err := client.GetPlatformArtifact(args[1])
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"left": left, "right": right, "diff": platformArtifactSafeDiff(left, right)}, func() error { return writePlatformArtifactDiff(c.stdout, left, right) })
		}),
	}
}

func (c *CLI) newAdminArtifactValidateCommand() *cobra.Command {
	opts := struct{ DryRun bool }{DryRun: true}
	cmd := &cobra.Command{
		Use:   "validate <artifact-id-or-generation>",
		Short: "Validate a platform artifact",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.ValidatePlatformArtifact(args[0], opts.DryRun)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writePlatformArtifactValidation(c.stdout, response) })
		}),
	}
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", opts.DryRun, "Only validate without updating artifact status")
	return cmd
}

func (c *CLI) newAdminArtifactReleaseCommand() *cobra.Command {
	opts := model.PlatformArtifactReleaseRequest{}
	overrideOpts := struct {
		KernelBreakGlass bool
		TTL              time.Duration
		Confirmation     string
		Target           string
	}{TTL: 5 * time.Minute}
	cmd := &cobra.Command{
		Use:   "release <artifact-id-or-generation>",
		Short: "Release a validated platform artifact",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.ReleaseChannel) == "" {
				return fmt.Errorf("--channel is required: shadow, gray, or full")
			}
			if opts.SoftOverride && overrideOpts.KernelBreakGlass {
				return fmt.Errorf("--soft-override and --kernel-break-glass are mutually exclusive")
			}
			if opts.SoftOverride && strings.TrimSpace(opts.Reason) == "" {
				return fmt.Errorf("--reason is required with --soft-override")
			}
			if overrideOpts.KernelBreakGlass {
				if overrideOpts.TTL <= 0 || overrideOpts.TTL > platformsafety.KernelBreakGlassMaxTTL {
					return fmt.Errorf("--break-glass-ttl must be positive and no greater than %s", platformsafety.KernelBreakGlassMaxTTL)
				}
				if strings.TrimSpace(overrideOpts.Confirmation) == "" || strings.TrimSpace(overrideOpts.Target) == "" {
					return fmt.Errorf("--confirm-kernel-bypass and --confirm-target are required with --kernel-break-glass")
				}
				if strings.TrimSpace(overrideOpts.Confirmation) != platformsafety.KernelBreakGlassConfirmation {
					return fmt.Errorf("--confirm-kernel-bypass must exactly equal %s", platformsafety.KernelBreakGlassConfirmation)
				}
				if strings.TrimSpace(overrideOpts.Target) != strings.TrimSpace(args[0]) {
					return fmt.Errorf("--confirm-target must exactly match the artifact id or generation argument")
				}
				opts.KernelBreakGlass = &model.PlatformKernelBreakGlassRequest{ExpiresAt: time.Now().UTC().Add(overrideOpts.TTL), Confirmation: overrideOpts.Confirmation, TargetConfirmation: overrideOpts.Target}
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			response, err := client.ReleasePlatformArtifact(args[0], opts)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writePlatformArtifactRelease(c.stdout, response) })
		},
	}
	cmd.Flags().StringVar(&opts.ReleaseChannel, "channel", "", "Release channel: shadow, gray, or full")
	cmd.Flags().StringVar(&opts.CanaryRuleRef, "canary-rule-ref", "", "Optional canary or gray rule reference")
	cmd.Flags().BoolVar(&opts.SoftOverride, "soft-override", false, "Skip non-kernel validation policy; requires --reason")
	cmd.Flags().BoolVar(&overrideOpts.KernelBreakGlass, "kernel-break-glass", false, "Use one operation-scoped Platform Safety Kernel recovery authorization")
	cmd.Flags().DurationVar(&overrideOpts.TTL, "break-glass-ttl", overrideOpts.TTL, "Kernel break-glass authorization validity, maximum 15m")
	cmd.Flags().StringVar(&overrideOpts.Confirmation, "confirm-kernel-bypass", "", "Must equal "+platformsafety.KernelBreakGlassConfirmation)
	cmd.Flags().StringVar(&overrideOpts.Target, "confirm-target", "", "Must exactly match the artifact id or generation")
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Release or override reason")
	cmd.Flags().StringVar(&opts.IdempotencyKey, "idempotency-key", "", "Stable idempotency key for retrying the same release")
	return cmd
}

func (c *CLI) newAdminArtifactVerifyLKGCommand() *cobra.Command {
	opts := model.PlatformArtifactVerifyLKGRequest{}
	stateOpts := platformArtifactVerificationEvidenceStateOptions{}
	cmd := &cobra.Command{
		Use:   "verify-lkg <release-id>",
		Short: "Verify a serving release and promote it to verified LKG",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.FencingToken <= 0 || strings.TrimSpace(opts.Reason) == "" {
				return fmt.Errorf("--fencing-token and --reason are required")
			}
			request, err := buildPlatformArtifactVerifyLKGWireRequest(opts, stateOpts, cmd.Flags().Changed)
			if err != nil {
				return err
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			response, err := doOpenAPI[platformArtifactReleaseEnvelope](client, opVerifyPlatformArtifactReleaseLKG, request, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writePlatformArtifactRelease(c.stdout, response) })
		},
	}
	cmd.Flags().Int64Var(&opts.FencingToken, "fencing-token", 0, "Current release fencing token")
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Verification reason")
	cmd.Flags().BoolVar(&opts.AllowInitialLKG, "allow-initial-lkg", false, "Explicitly allow an initial shadow release to seed verified LKG")
	cmd.Flags().BoolVar(&opts.Evidence.ConsumerConvergence, "consumer-convergence", false, "Required consumers converged")
	cmd.Flags().BoolVar(&opts.Evidence.LocalProbe, "local-probe", false, "Local apply and serving probes passed")
	cmd.Flags().BoolVar(&opts.Evidence.PlatformEvidence, "platform-evidence", false, "Public synthetic probes passed")
	cmd.Flags().BoolVar(&opts.Evidence.WatchWindow, "watch-window", false, "Required watch window completed")
	cmd.Flags().BoolVar(&opts.Evidence.BaselineMonotonic, "baseline-monotonic", false, "No new or worsened baseline blocker")
	cmd.Flags().BoolVar(&opts.Evidence.DatabaseRollbackCompatible, "database-rollback-compatible", false, "Database remains rollback compatible")
	cmd.Flags().StringVar(&stateOpts.ConsumerConvergence, "consumer-convergence-state", "", "Consumer convergence evidence: pass, fail, unknown, or stale")
	cmd.Flags().StringVar(&stateOpts.LocalProbe, "local-probe-state", "", "Local probe evidence: pass, fail, unknown, or stale")
	cmd.Flags().StringVar(&stateOpts.PlatformEvidence, "platform-evidence-state", "", "Public synthetic evidence: pass, fail, unknown, or stale")
	cmd.Flags().StringVar(&stateOpts.WatchWindow, "watch-window-state", "", "Watch window evidence: pass, fail, unknown, or stale")
	cmd.Flags().StringVar(&stateOpts.BaselineMonotonic, "baseline-monotonic-state", "", "Baseline monotonicity evidence: pass, fail, unknown, or stale")
	cmd.Flags().StringVar(&stateOpts.DatabaseRollbackCompatible, "database-rollback-compatible-state", "", "Database rollback evidence: pass, fail, unknown, or stale")
	cmd.Flags().StringVar(&opts.Evidence.ExpectedConsumerSetID, "expected-consumer-set", "", "Expected consumer set identifier")
	cmd.Flags().StringArrayVar(&opts.Evidence.EvidenceRefs, "evidence-ref", nil, "Evidence reference (repeatable)")
	return cmd
}

func (c *CLI) newAdminArtifactRollbackCommand() *cobra.Command {
	opts := model.PlatformArtifactRollbackRequest{}
	overrideOpts := struct {
		KernelBreakGlass bool
		TTL              time.Duration
		Confirmation     string
		Target           string
	}{TTL: 5 * time.Minute}
	cmd := &cobra.Command{
		Use:   "rollback <artifact-id-or-generation>",
		Short: "Roll back by publishing a previous artifact generation",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.ToGeneration) == "" || strings.TrimSpace(opts.Reason) == "" {
				return fmt.Errorf("--to-generation and --reason are required")
			}
			if opts.SoftOverride && overrideOpts.KernelBreakGlass {
				return fmt.Errorf("--soft-override and --kernel-break-glass are mutually exclusive")
			}
			if overrideOpts.KernelBreakGlass {
				if overrideOpts.TTL <= 0 || overrideOpts.TTL > platformsafety.KernelBreakGlassMaxTTL {
					return fmt.Errorf("--break-glass-ttl must be positive and no greater than %s", platformsafety.KernelBreakGlassMaxTTL)
				}
				if strings.TrimSpace(overrideOpts.Confirmation) == "" || strings.TrimSpace(overrideOpts.Target) == "" {
					return fmt.Errorf("--confirm-kernel-bypass and --confirm-target are required with --kernel-break-glass")
				}
				if strings.TrimSpace(overrideOpts.Confirmation) != platformsafety.KernelBreakGlassConfirmation {
					return fmt.Errorf("--confirm-kernel-bypass must exactly equal %s", platformsafety.KernelBreakGlassConfirmation)
				}
				if strings.TrimSpace(overrideOpts.Target) != strings.TrimSpace(opts.ToGeneration) {
					return fmt.Errorf("--confirm-target must exactly match --to-generation")
				}
				opts.KernelBreakGlass = &model.PlatformKernelBreakGlassRequest{ExpiresAt: time.Now().UTC().Add(overrideOpts.TTL), Confirmation: overrideOpts.Confirmation, TargetConfirmation: overrideOpts.Target}
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			response, err := doOpenAPI[platformArtifactReleaseEnvelope](client, opRollbackPlatformArtifact, opts, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writePlatformArtifactRelease(c.stdout, response) })
		},
	}
	cmd.Flags().StringVar(&opts.ReleaseChannel, "channel", "full", "Release channel: shadow, gray, or full")
	cmd.Flags().StringVar(&opts.ToGeneration, "to-generation", "", "Previously validated generation to publish")
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Rollback reason")
	cmd.Flags().BoolVar(&opts.SoftOverride, "soft-override", false, "Skip non-kernel validation policy")
	cmd.Flags().BoolVar(&overrideOpts.KernelBreakGlass, "kernel-break-glass", false, "Use one operation-scoped Platform Safety Kernel recovery authorization")
	cmd.Flags().DurationVar(&overrideOpts.TTL, "break-glass-ttl", overrideOpts.TTL, "Kernel break-glass authorization validity, maximum 15m")
	cmd.Flags().StringVar(&overrideOpts.Confirmation, "confirm-kernel-bypass", "", "Must equal "+platformsafety.KernelBreakGlassConfirmation)
	cmd.Flags().StringVar(&overrideOpts.Target, "confirm-target", "", "Must exactly match --to-generation")
	cmd.Flags().StringVar(&opts.CanaryRuleRef, "canary-rule-ref", "", "Optional canary or gray rule reference")
	return cmd
}

func (c *CLI) newAdminArtifactConsumersCommand() *cobra.Command {
	return newClientOneArgCmd(c, "consumers <artifact-id-or-generation>", "List consumers for an artifact scope", nil, cobra.ExactArgs(1), false, (*Client).ListPlatformArtifactConsumers, "consumers", writePlatformConsumers)
}

func (c *CLI) newAdminArtifactLKGCommand() *cobra.Command {
	return newClientOneArgCmd(c, "lkg <artifact-id-or-generation>", "Show last-known-good snapshot for an artifact scope", nil, cobra.ExactArgs(1), false, (*Client).GetPlatformArtifactLKG, "lkg", writePlatformLKG)
}

func (c *CLI) newAdminFailureContractCommand() *cobra.Command {
	return newGroupCmd("failure-contract",
		"Inspect subsystem failure contracts", []string{"failure-contracts"},
		&cobra.Command{
			Use:     "ls",
			Aliases: []string{"list"},
			Short:   "List subsystem failure contracts",
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				contracts, err := doOpenAPIQueryField[[]model.SubsystemFailureContract](client, opListSubsystemFailureContracts, nil, nil, "contracts")
				if err != nil {
					return err
				}
				return c.renderJSONOr(map[string]any{"contracts": contracts}, func() error { return writeFailureContractTable(c.stdout, contracts) })
			}),
		},
		&cobra.Command{
			Use:   "show <subsystem>",
			Short: "Show one subsystem failure contract",
			Args:  cobra.ExactArgs(1),
			RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
				contract, err := doOpenAPI[model.SubsystemFailureContract](client, opGetSubsystemFailureContract, nil, args[0])
				if err != nil {
					return err
				}
				return c.renderJSONOr(map[string]any{"contract": contract}, func() error { return writeFailureContract(c.stdout, contract) })
			}),
		})
}

func writePlatformArtifactTable(w io.Writer, artifacts []model.PlatformArtifact) error {
	return writeTabTable(w,
		"ID\tKIND\tSCOPE\tGENERATION\tSTATUS\tHASH\tUPDATED", func(tw *errWriter) {
			for _, artifact := range artifacts {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					artifact.ID,
					artifact.ArtifactKind,
					firstNonEmpty(artifact.ScopeKey, "-"),
					artifact.Generation,
					artifact.Status,
					shortHash(artifact.ContentHash),
					formatTime(artifact.UpdatedAt))
			}
		})
}

func writePlatformArtifact(w io.Writer, artifact model.PlatformArtifact) error {
	if err := writeKVs(w, "id", artifact.ID, "kind", artifact.ArtifactKind, "scope", firstNonEmpty(artifact.ScopeKey, "-"), "generation", artifact.Generation, "status", artifact.Status, "content_hash", artifact.ContentHash, "compatibility_floor", firstNonEmpty(artifact.CompatibilityFloor, "-"), "top_level_keys", strings.Join(platformArtifactTopLevelKeys(artifact), ","), "created_at", formatTime(artifact.CreatedAt), "updated_at", formatTime(artifact.UpdatedAt)); err != nil {
		return err
	}
	if len(artifact.ValidationResults) == 0 {
		return nil
	}
	_, _ = fmt.Fprintln(w)
	return writePlatformArtifactValidationResults(w, artifact.ValidationResults)
}

func writePlatformArtifactValidation(w io.Writer, response platformArtifactValidationEnvelope) error {
	if err := writeKVs(w, "artifact", response.Artifact.ID, "generation", response.Artifact.Generation, "pass", fmt.Sprintf("%t", response.Pass), "dry_run", fmt.Sprintf("%t", response.DryRun)); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(w)
	return writePlatformArtifactValidationResults(w, response.Results)
}

func writePlatformArtifactValidationResults(w io.Writer, results []model.PlatformArtifactValidationResult) error {
	return writeTabTable(w,
		"CHECK\tPASS\tSEVERITY\tMESSAGE", func(tw *errWriter) {
			for _, result := range results {
				tw.Printf("%s\t%t\t%s\t%s\n", result.Name, result.Pass, result.Severity, firstNonEmpty(result.Message, "-"))
			}
		})
}

func writePlatformArtifactRelease(w io.Writer, response platformArtifactReleaseEnvelope) error {
	return writeKVs(w, "artifact", response.Artifact.ID, "generation", response.Artifact.Generation, "release", response.Release.ID, "channel", response.Release.ReleaseChannel, "status", response.Release.Status, "verification_state", firstNonEmpty(response.Release.VerificationState, "-"), "fencing_token", fmt.Sprintf("%d", response.Release.FencingToken), "pinned_rollback_generation", firstNonEmpty(response.Release.PinnedRollbackGeneration, "-"), "override_mode", firstNonEmpty(response.Release.OverrideMode, "none"), "override_expires_at", formatPlatformOptionalTime(response.Release.OverrideExpiresAt), "bypassed_invariants", strings.Join(response.Release.BypassedInvariants, ","), "message", response.Message.ID, "lkg_generation", platformLKGGeneration(response.LKG))
}

func formatPlatformOptionalTime(value *time.Time) string {
	if value == nil {
		return "-"
	}
	return formatTime(value.UTC())
}

func writePlatformArtifactDiff(w io.Writer, left, right model.PlatformArtifact) error {
	diff := platformArtifactSafeDiff(left, right)
	return writeKVs(w, "left_generation", left.Generation, "right_generation", right.Generation, "left_hash", left.ContentHash, "right_hash", right.ContentHash, "hash_equal", fmt.Sprintf("%t", left.ContentHash == right.ContentHash), "added_keys", strings.Join(diff["added_keys"], ","), "removed_keys", strings.Join(diff["removed_keys"], ","), "common_keys", strings.Join(diff["common_keys"], ","), "values", "redacted")
}

func platformArtifactSafeDiff(left, right model.PlatformArtifact) map[string][]string {
	leftKeys := stringSet(platformArtifactTopLevelKeys(left))
	rightKeys := stringSet(platformArtifactTopLevelKeys(right))
	return map[string][]string{"added_keys": sortedSetDifference(rightKeys, leftKeys), "removed_keys": sortedSetDifference(leftKeys, rightKeys), "common_keys": sortedSetIntersection(leftKeys, rightKeys)}
}

func platformArtifactTopLevelKeys(artifact model.PlatformArtifact) []string {
	keys := make([]string, 0, len(artifact.Content))
	for key := range artifact.Content {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func writePlatformConsumers(w io.Writer, consumers []model.PlatformConsumerInstance) error {
	return writeTabTable(w,
		"CONSUMER\tCOMPONENT\tNODE\tDESIRED\tACTUAL\tLKG\tAPPLY\tPROBE\tUPDATED", func(tw *errWriter) {
			for _, consumer := range consumers {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					consumer.ConsumerID,
					firstNonEmpty(consumer.Component, "-"),
					firstNonEmpty(consumer.NodeID, "-"),
					firstNonEmpty(consumer.DesiredGeneration, "-"),
					firstNonEmpty(consumer.ActualGeneration, "-"),
					firstNonEmpty(consumer.LKGGeneration, "-"),
					firstNonEmpty(consumer.ApplyStatus, "-"),
					firstNonEmpty(consumer.ProbeStatus, "-"),
					formatTime(consumer.UpdatedAt))
			}
		})
}

func writePlatformLKG(w io.Writer, lkg *model.PlatformLKGSnapshot) error {
	if lkg == nil {
		_, err := fmt.Fprintln(w, "No LKG snapshot.")
		return err
	}
	return writeKVs(w, "id", lkg.ID, "artifact", lkg.ArtifactID, "kind", lkg.ArtifactKind, "scope", lkg.ScopeKey, "generation", lkg.Generation, "content_hash", lkg.ContentHash, "verified_by_release", firstNonEmpty(lkg.VerifiedByReleaseID, "-"), "evidence_hash", firstNonEmpty(lkg.VerificationEvidenceHash, "-"), "expires_at", formatTime(lkg.ExpiresAt))
}

func writeFailureContractTable(w io.Writer, contracts []model.SubsystemFailureContract) error {
	return writeTabTable(w,
		"SUBSYSTEM\tMODES\tSIGNALS\tAUTO_QUARANTINE\tAUTO_REPAIR\tHUMAN_REQUIRED", func(tw *errWriter) {
			for _, contract := range contracts {
				tw.Printf("%s\t%d\t%d\t%t\t%t\t%t\n",
					contract.Subsystem,
					len(contract.FailureModes),
					len(contract.DetectionSignals),
					contract.AutomaticQuarantineAllowed,
					contract.AutomaticRepairAllowed,
					contract.HumanApprovalRequired)
			}
		})
}

func writeFailureContract(w io.Writer, contract model.SubsystemFailureContract) error {
	return writeKVs(w, "subsystem", contract.Subsystem, "summary", firstNonEmpty(contract.Summary, "-"), "failure_modes", failureModeIDs(contract.FailureModes), "detection_signals", detectionSignalNames(contract.DetectionSignals), "automatic_quarantine", fmt.Sprintf("%t", contract.AutomaticQuarantineAllowed), "automatic_repair", fmt.Sprintf("%t", contract.AutomaticRepairAllowed), "human_required", fmt.Sprintf("%t", contract.HumanApprovalRequired), "runbook", firstNonEmpty(contract.RunbookRef, "-"))
}

func failureModeIDs(modes []model.FailureMode) string {
	values := make([]string, 0, len(modes))
	for _, mode := range modes {
		values = append(values, mode.ID)
	}
	return strings.Join(values, ",")
}

func detectionSignalNames(signals []model.DetectionSignal) string {
	values := make([]string, 0, len(signals))
	for _, signal := range signals {
		values = append(values, signal.Name)
	}
	return strings.Join(values, ",")
}

func platformLKGGeneration(lkg *model.PlatformLKGSnapshot) string {
	if lkg == nil {
		return "-"
	}
	return lkg.Generation
}

func shortHash(value string) string {
	value = strings.TrimSpace(value)
	if len(value) <= 19 {
		return value
	}
	if strings.HasPrefix(value, "sha256:") && len(value) > len("sha256:")+12 {
		return value[:len("sha256:")+12]
	}
	return value[:19]
}

func stringSet(values []string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, value := range values {
		out[value] = struct{}{}
	}
	return out
}

func sortedSetDifference(left, right map[string]struct{}) []string {
	out := []string{}
	for value := range left {
		if _, ok := right[value]; !ok {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func sortedSetIntersection(left, right map[string]struct{}) []string {
	out := []string{}
	for value := range left {
		if _, ok := right[value]; ok {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}
