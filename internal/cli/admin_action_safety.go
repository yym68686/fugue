package cli

import (
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"os"
	"sort"
	"strings"
)

func (c *CLI) newAdminActionContractCommand() *cobra.Command {
	return newGroupCmd("action-contract",
		"Inspect bounded automatic action contracts", nil, c.newAdminActionContractListCommand(),
		c.newAdminActionContractShowCommand())
}

func (c *CLI) newAdminActionContractListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List registered automatic action contracts", []string{"list"}, cobra.NoArgs, (*Client).ListAutomaticActionContracts, "contracts", writeAutomaticActionContractTable)
}

func (c *CLI) newAdminActionContractShowCommand() *cobra.Command {
	return newClientOneArgCmd(c, "show <contract-id>", "Show one automatic action contract", nil, cobra.ExactArgs(1), false, (*Client).GetAutomaticActionContract, "contract", writeAutomaticActionContract)
}

func (c *CLI) newAdminActionSafetyCommand() *cobra.Command {
	return newGroupCmd("action-safety",
		"Dry-run the central automatic action safety evaluator", nil, c.newAdminActionSafetyEvaluateCommand())
}

func (c *CLI) newAdminActionSafetyEvaluateCommand() *cobra.Command {
	opts := struct {
		File string
	}{}
	cmd := &cobra.Command{
		Use:   "evaluate",
		Short: "Evaluate a JSON action request without executing the action",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.File) == "" {
				return fmt.Errorf("--file is required; use - for stdin")
			}
			request, err := readActionSafetyRequest(opts.File, cmd.InOrStdin())
			if err != nil {
				return err
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			decision, err := doOpenAPI[model.ActionSafetyDecision](client, opEvaluateActionSafety, request)
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"decision": decision}, func() error { return writeActionSafetyDecision(c.stdout, decision) })
		},
	}
	cmd.Flags().StringVarP(&opts.File, "file", "f", "", "ActionSafetyRequest JSON file, or - for stdin")
	return cmd
}

func readActionSafetyRequest(path string, stdin io.Reader) (model.ActionSafetyRequest, error) {
	var reader io.Reader
	if strings.TrimSpace(path) == "-" {
		reader = stdin
	} else {
		file, err := os.Open(strings.TrimSpace(path))
		if err != nil {
			return model.ActionSafetyRequest{}, fmt.Errorf("open action safety request: %w", err)
		}
		defer file.Close()
		reader = file
	}
	var request model.ActionSafetyRequest
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return model.ActionSafetyRequest{}, fmt.Errorf("decode action safety request: %w", err)
	}
	return request, nil
}

func writeAutomaticActionContractTable(w io.Writer, contracts []model.AutomaticActionContract) error {
	sorted := append([]model.AutomaticActionContract(nil), contracts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	return writeTabTable(w,
		"CONTRACT\tACTION\tSCOPE\tGATE\tTTL\tENABLE_ENV\tKILL_SWITCH\tRUNBOOK", func(tw *errWriter) {
			for _, contract := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					firstNonEmpty(contract.ID, "-"),
					firstNonEmpty(contract.ActionType, "-"),
					firstNonEmpty(contract.Scope, "-"),
					firstNonEmpty(contract.GatePolicyID, "-"),
					firstNonEmpty(contract.TTL, "-"),
					firstNonEmpty(contract.EnableEnv, "-"),
					firstNonEmpty(contract.KillSwitchEnv, "-"),
					firstNonEmpty(contract.RunbookRef, "-"))
			}
		})
}

func writeAutomaticActionContract(w io.Writer, contract model.AutomaticActionContract) error {
	return writeKVs(w, "contract_id", firstNonEmpty(contract.ID, "-"), "action_type", firstNonEmpty(contract.ActionType, "-"), "scope", firstNonEmpty(contract.Scope, "-"), "trigger_invariant", firstNonEmpty(contract.TriggerInvariant, "-"), "required_evidence", stringsJoin(contract.RequiredEvidence), "gate_policy", firstNonEmpty(contract.GatePolicyID, "-"), "ttl", firstNonEmpty(contract.TTL, "-"), "minimum_samples", fmt.Sprintf("%d", contract.MinimumSamples), "minimum_failure_domains", fmt.Sprintf("%d", contract.MinimumFailureDomains), "soak_min_duration", firstNonEmpty(contract.SoakMinDuration, "-"), "recovery_condition", firstNonEmpty(contract.RecoveryCondition, "-"), "rollback_action", firstNonEmpty(contract.RollbackAction, "-"), "enable_env", firstNonEmpty(contract.EnableEnv, "-"), "kill_switch", firstNonEmpty(contract.KillSwitchEnv, "-"), "allowed_modes", stringsJoin(contract.AllowedModes), "requires_rollback_target", fmt.Sprintf("%t", contract.RequiresRollbackTarget), "requires_audit", fmt.Sprintf("%t", contract.RequiresAudit), "requires_wal", fmt.Sprintf("%t", contract.RequiresWAL), "requires_idempotency_key", fmt.Sprintf("%t", contract.RequiresIdempotencyKey), "requires_fencing_token", fmt.Sprintf("%t", contract.RequiresFencingToken), "runbook", firstNonEmpty(contract.RunbookRef, "-"))
}

func writeActionSafetyDecision(w io.Writer, decision model.ActionSafetyDecision) error {
	return writeOut(w, func(out *errWriter) {
		out.KVs("pass", fmt.Sprintf("%t", decision.Pass), "allowed", fmt.Sprintf("%t", decision.Allowed), "would_action", fmt.Sprintf("%t", decision.WouldAction), "production_mutation_allowed", fmt.Sprintf("%t", decision.ProductionMutationAllowed), "effective_mode", firstNonEmpty(decision.EffectiveMode, "-"), "contract_id", firstNonEmpty(decision.ContractID, "-"), "gate_policy", firstNonEmpty(decision.GatePolicyID, "-"), "subject", firstNonEmpty(decision.Subject, "-"), "expires_at", formatOptionalTimePtr(decision.ExpiresAt), "blast_radius_pass", fmt.Sprintf("%t", decision.BlastRadius.Pass), "blast_radius_reason", firstNonEmpty(decision.BlastRadius.Reason, "-"), "generated_at", formatTime(decision.GeneratedAt))
		if len(decision.Violations) == 0 {
			return
		}
		out.Println("violations:")
		for _, violation := range decision.Violations {
			out.Printf("- %s: %s\n", violation.Code, violation.Message)
		}
	})
}
