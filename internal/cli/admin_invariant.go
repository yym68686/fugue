package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
)

func (c *CLI) newAdminInvariantCommand() *cobra.Command {
	return newGroupCmd("invariant",
		"Inspect platform safety and resilience invariants", nil, c.newAdminInvariantListCommand(),
		c.newAdminInvariantShowCommand(),
		c.newAdminInvariantInventoryCommand())
}

func (c *CLI) newAdminInvariantListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List registered platform invariants", []string{"list"}, cobra.NoArgs, (*Client).ListInvariantDefinitions, "invariants", writeInvariantDefinitionTable)
}

func (c *CLI) newAdminInvariantShowCommand() *cobra.Command {
	return newClientOneArgCmd(c, "show <invariant-id>", "Show one registered platform invariant", nil, cobra.ExactArgs(1), false, (*Client).GetInvariantDefinition, "invariant", writeInvariantDefinition)
}

func (c *CLI) newAdminInvariantInventoryCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "inventory",
		Short: "Show the platform control-loop implementation inventory",
		Args:  cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			inventory, err := doOpenAPI[model.PlatformControlInventory](client, opGetPlatformControlInventory, nil)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(map[string]any{"inventory": inventory})
			}
			if err := writeKVs(c.stdout, "artifact_kinds", fmt.Sprintf("%d", len(inventory.ArtifactKinds)), "consumers", fmt.Sprintf("%d", len(inventory.Consumers)), "gate_policies", fmt.Sprintf("%d", len(inventory.GatePolicies)), "automatic_actions", fmt.Sprintf("%d", len(inventory.AutomaticActions)), "release_signals", fmt.Sprintf("%d", len(inventory.ReleaseSignals)), "synthetic_probes", fmt.Sprintf("%d", len(inventory.SyntheticProbes)), "lkg_policies", fmt.Sprintf("%d", len(inventory.LKGPolicies)), "mechanisms", fmt.Sprintf("%d", len(inventory.Mechanisms)), "generated_at", formatTime(inventory.GeneratedAt)); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			if err := writePlatformControlMechanismTable(c.stdout, inventory.Mechanisms); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return writePlatformLKGPolicyTable(c.stdout, inventory.LKGPolicies)
		}),
	}
}

func writeInvariantDefinitionTable(w io.Writer, invariants []model.InvariantDefinition) error {
	sorted := append([]model.InvariantDefinition(nil), invariants...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	return writeTabTable(w,
		"INVARIANT\tCATEGORY\tSCOPE\tMODE\tSEVERITY\tACTION\tRUNBOOK", func(tw *errWriter) {
			for _, invariant := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(invariant.ID, "-"),
					firstNonEmpty(invariant.Category, "-"),
					firstNonEmpty(invariant.Scope, "-"),
					firstNonEmpty(invariant.DefaultMode, "-"),
					firstNonEmpty(invariant.Severity, "-"),
					firstNonEmpty(invariant.AutomaticActionContractID, "-"),
					firstNonEmpty(invariant.RunbookRef, "-"))
			}
		})
}

func writeInvariantDefinition(w io.Writer, invariant model.InvariantDefinition) error {
	return writeKVs(w, "invariant_id", firstNonEmpty(invariant.ID, "-"), "category", firstNonEmpty(invariant.Category, "-"), "scope", firstNonEmpty(invariant.Scope, "-"), "subject", firstNonEmpty(invariant.Subject, "-"), "owner", firstNonEmpty(invariant.Owner, "-"), "description", firstNonEmpty(invariant.Description, "-"), "severity", firstNonEmpty(invariant.Severity, "-"), "default_mode", firstNonEmpty(invariant.DefaultMode, "-"), "hard_gate", fmt.Sprintf("%t", invariant.HardGate), "evidence_sources", stringsJoin(invariant.EvidenceSources), "evidence_max_age", firstNonEmpty(invariant.EvidenceFreshnessPolicy.MaxAge, "-"), "minimum_sources", fmt.Sprintf("%d", invariant.EvidenceFreshnessPolicy.MinimumSources), "minimum_failure_domains", fmt.Sprintf("%d", invariant.EvidenceFreshnessPolicy.MinimumFailureDomains), "unknown_behavior", firstNonEmpty(invariant.UnknownBehavior, "-"), "stale_behavior", firstNonEmpty(invariant.StaleBehavior, "-"), "gate_policy", firstNonEmpty(invariant.GatePolicyID, "-"), "automatic_action_contract", firstNonEmpty(invariant.AutomaticActionContractID, "-"), "non_bypassable", fmt.Sprintf("%t", invariant.NonBypassable), "runbook", firstNonEmpty(invariant.RunbookRef, "-"))
}

func writePlatformControlMechanismTable(w io.Writer, mechanisms []model.PlatformControlMechanism) error {
	sorted := append([]model.PlatformControlMechanism(nil), mechanisms...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	return writeTabTable(w,
		"MECHANISM\tCATEGORY\tSTATUS\tMODE\tIMPLEMENTATION", func(tw *errWriter) {
			for _, mechanism := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(mechanism.ID, "-"),
					firstNonEmpty(mechanism.Category, "-"),
					firstNonEmpty(mechanism.Status, "-"),
					firstNonEmpty(mechanism.Mode, "-"),
					firstNonEmpty(mechanism.ImplementationRef, "-"))
			}
		})
}

func writePlatformLKGPolicyTable(w io.Writer, policies []model.PlatformLKGPolicyDefinition) error {
	sorted := append([]model.PlatformLKGPolicyDefinition(nil), policies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ArtifactKind < sorted[j].ArtifactKind })
	return writeTabTable(w,
		"ARTIFACT\tSTORAGE\tPATH_ENV\tMAX_AGE\tMAX_STALE\tGENERATIONS\tARCHIVE_LIMIT\tEXPIRY", func(tw *errWriter) {
			for _, policy := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%d\t%d\t%s\n",
					firstNonEmpty(policy.ArtifactKind, "-"),
					firstNonEmpty(policy.StorageLocation, "-"),
					firstNonEmpty(policy.CachePathEnv, "-"),
					firstNonEmpty(policy.MaxAge, "-"),
					firstNonEmpty(policy.MaxStale, "-"),
					policy.MinimumGenerations,
					policy.ArchiveLimit,
					firstNonEmpty(policy.ExpiryBehavior, "-"))
			}
		})
}
