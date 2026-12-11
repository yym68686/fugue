package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strings"
)

func (c *CLI) newAdminGateCommand() *cobra.Command {
	return newGroupCmd("gate",
		"Inspect and promote platform release safety gates", nil, c.newAdminGateListCommand(),
		c.newAdminGateShowCommand(),
		c.newAdminGatePromoteCommand())
}

func (c *CLI) newAdminGateListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List platform gate policies", []string{"list"}, cobra.NoArgs, (*Client).ListGatePolicies, "policies", writeGatePolicyTable)
}

func (c *CLI) newAdminGateShowCommand() *cobra.Command {
	return newClientOneArgCmd(c, "show <gate-id>", "Show one gate policy", nil, cobra.ExactArgs(1), false, (*Client).GetGatePolicy, "policy", writeGatePolicy)
}

func (c *CLI) newAdminGatePromoteCommand() *cobra.Command {
	opts := struct {
		Mode    string
		Reason  string
		Canary  []string
		Release string
	}{}
	cmd := &cobra.Command{
		Use:   "promote <gate-id>",
		Short: "Promote a gate policy to shadow, canary, enforced, or disabled",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.Mode) == "" {
				return fmt.Errorf("--mode is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			response, err := client.PromoteGatePolicy(args[0], model.GatePolicyPromoteRequest{Mode: opts.Mode, Reason: opts.Reason, CanaryScopes: opts.Canary, IntroducedByRelease: opts.Release})
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writeGatePolicy(c.stdout, response.Policy); err != nil {
				return err
			}
			_, err = fmt.Fprintf(
				c.stdout,
				"\nartifact_generation=%s\nrelease_id=%s\nrelease_channel=%s\nverification_state=%s\nfencing_token=%d\nverify_command=fugue admin artifact verify-lkg %s --fencing-token %d --reason %q\n",
				response.Artifact.Generation,
				response.Release.ID,
				response.Release.ReleaseChannel,
				firstNonEmpty(response.Release.VerificationState, "-"),
				response.Release.FencingToken,
				response.Release.ID,
				response.Release.FencingToken,
				"gate policy evidence verified",
			)
			return err
		},
	}
	cmd.Flags().StringVar(&opts.Mode, "mode", "", "Target mode: shadow, canary, enforced, or disabled")
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Promotion reason")
	cmd.Flags().StringArrayVar(&opts.Canary, "canary-scope", nil, "Canary failure-domain scope (repeatable)")
	cmd.Flags().StringVar(&opts.Release, "introduced-by-release", "", "Git SHA or release id that introduced this gate")
	return cmd
}

func writeGatePolicyTable(w io.Writer, policies []model.GatePolicy) error {
	sorted := append([]model.GatePolicy(nil), policies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	return writeTabTable(w,
		"GATE\tMODE\tSCOPE\tKILL_SWITCH\tSOAK\tCANARY\tRUNBOOK", func(tw *errWriter) {
			for _, policy := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(policy.ID, "-"),
					firstNonEmpty(policy.Mode, "-"),
					firstNonEmpty(policy.Scope, "-"),
					firstNonEmpty(policy.KillSwitchEnv, "-"),
					firstNonEmpty(policy.SoakMinDuration, "-"),
					stringsJoin(policy.CanaryFailureDomains),
					firstNonEmpty(policy.RunbookRef, "-"))
			}
		})
}

func writeGatePolicy(w io.Writer, policy model.GatePolicy) error {
	return writeKVs(w, "gate_id", firstNonEmpty(policy.ID, "-"), "description", firstNonEmpty(policy.Description, "-"), "mode", firstNonEmpty(policy.Mode, "-"), "default_mode", firstNonEmpty(policy.DefaultMode, "-"), "scope", firstNonEmpty(policy.Scope, "-"), "introduced_by_release", firstNonEmpty(policy.IntroducedByRelease, "-"), "soak_started_at", formatOptionalTimePtr(policy.SoakStartedAt), "soak_min_duration", firstNonEmpty(policy.SoakMinDuration, "-"), "minimum_samples", fmt.Sprintf("%d", policy.MinimumSamples), "minimum_failure_domains", fmt.Sprintf("%d", policy.MinimumFailureDomains), "canary_failure_domains", stringsJoin(policy.CanaryFailureDomains), "kill_switch", firstNonEmpty(policy.KillSwitchEnv, "-"), "rollback_on", stringsJoin(policy.RollbackOn), "runbook", firstNonEmpty(policy.RunbookRef, "-"), "updated_at", formatTime(policy.UpdatedAt), "updated_by", firstNonEmpty(policy.UpdatedBy, "-"), "promotion_reason", firstNonEmpty(policy.PromotionReason, "-"))
}
