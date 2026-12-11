package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"sort"
	"strconv"
	"strings"
)

func (c *CLI) newAdminAutomationCommand() *cobra.Command {
	return newGroupCmd("automation",
		"Inspect unified system and user automation policies", nil, c.newAdminAutomationListCommand(),
		c.newAdminAutomationShowCommand())
}

func (c *CLI) newAdminAutomationListCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List managed automation policies",
		Args:    cobra.NoArgs,
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := doOpenAPI[model.AutomationPolicyListResponse](client, opListAutomationPolicies, nil)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeAutomationPolicyTable(c.stdout, response.Policies) })
		}),
	}
}

func (c *CLI) newAdminAutomationShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "show <policy-id>",
		Short: "Show one managed automation policy",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			policy, err := doOpenAPI[model.AutomationPolicy](client, opGetAutomationPolicy, nil, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(model.AutomationPolicyResponse{Policy: policy}, func() error { return writeAutomationPolicy(c.stdout, policy) })
		}),
	}
}

func writeAutomationPolicyTable(w io.Writer, policies []model.AutomationPolicy) error {
	sorted := append([]model.AutomationPolicy(nil), policies...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].ID < sorted[j].ID
	})
	return writeTabTable(w,
		"POLICY\tOWNER\tKIND\tSCOPE\tMODE\tACTIONS\tRULES\tMANAGED", func(tw *errWriter) {
			for _, policy := range sorted {
				tw.Printf("%s\t%s\t%s\t%s\t%s\t%s\t%d\t%t\n",
					firstNonEmpty(policy.ID, "-"),
					firstNonEmpty(policy.OwnerType, "-"),
					firstNonEmpty(policy.Kind, "-"),
					automationScopeDisplay(policy.Scope),
					firstNonEmpty(policy.Mode, "-"),
					automationActionTypes(policy.Rules),
					len(policy.Rules),
					policy.Managed)
			}
		})
}

func writeAutomationPolicy(w io.Writer, policy model.AutomationPolicy) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeKVs(out, "policy_id", firstNonEmpty(policy.ID, "-"), "name", firstNonEmpty(policy.Name, "-"), "description", firstNonEmpty(policy.Description, "-"), "kind", firstNonEmpty(policy.Kind, "-"), "owner_type", firstNonEmpty(policy.OwnerType, "-"), "tenant_id", firstNonEmpty(policy.TenantID, "-"), "project_id", firstNonEmpty(policy.ProjectID, "-"), "scope", automationScopeDisplay(policy.Scope), "mode", firstNonEmpty(policy.Mode, "-"), "priority", fmt.Sprintf("%d", policy.Priority), "managed", fmt.Sprintf("%t", policy.Managed), "source_ref", firstNonEmpty(policy.SourceRef, "-"), "generation", fmt.Sprintf("%d", policy.Generation), "created_at", formatTime(policy.CreatedAt), "updated_at", formatTime(policy.UpdatedAt)))
		if len(policy.Metadata) > 0 {
			out.Println("metadata:")
			out.Do(writeStringMap(out, policy.Metadata))
		}
		for index, rule := range policy.Rules {
			out.Printf("\nrule[%d]:\n", index)
			requestMetric := "-"
			requestWindow := "-"
			requestStatusCodes := "-"
			requestErrorClasses := "-"
			if selector := rule.Trigger.RequestMetric; selector != nil {
				requestMetric = firstNonEmpty(selector.Metric, "-")
				requestWindow = firstNonEmpty(selector.Window, "-")
				requestStatusCodes = automationStatusCodesDisplay(selector.StatusCodes)
				requestErrorClasses = stringsJoin(selector.ErrorClasses)
			}
			out.Do(writeKVs(out, "id", firstNonEmpty(rule.ID, "-"), "description", firstNonEmpty(rule.Description, "-"), "trigger_type", firstNonEmpty(rule.Trigger.Type, "-"), "trigger_source", firstNonEmpty(rule.Trigger.Source, "-"), "request_metric", requestMetric, "request_window", requestWindow, "request_status_codes", requestStatusCodes, "request_error_classes", requestErrorClasses, "invariant_id", firstNonEmpty(rule.Trigger.InvariantID, "-"), "required_evidence", stringsJoin(rule.Trigger.RequiredEvidence), "minimum_samples", fmt.Sprintf("%d", rule.Trigger.MinimumSamples), "minimum_failure_domains", fmt.Sprintf("%d", rule.Trigger.MinimumFailureDomains), "action_type", firstNonEmpty(rule.Action.Type, "-"), "gate_policy", firstNonEmpty(rule.Safety.GatePolicyID, "-"), "action_contract", firstNonEmpty(rule.Safety.ActionContractID, "-"), "ttl", firstNonEmpty(rule.Safety.TTL, "-"), "recovery_condition", firstNonEmpty(rule.Safety.RecoveryCondition, "-"), "rollback_action", firstNonEmpty(rule.Safety.RollbackAction, "-"), "requires_rollback_target", fmt.Sprintf("%t", rule.Safety.RequiresRollbackTarget), "requires_audit", fmt.Sprintf("%t", rule.Safety.RequiresAudit), "requires_wal", fmt.Sprintf("%t", rule.Safety.RequiresWAL), "requires_idempotency_key", fmt.Sprintf("%t", rule.Safety.RequiresIdempotencyKey), "requires_fencing_token", fmt.Sprintf("%t", rule.Safety.RequiresFencingToken)))
			if len(rule.Action.Parameters) > 0 {
				out.Println("action_parameters:")
				out.Do(writeStringMap(out, rule.Action.Parameters))
			}
		}
	})
}

func automationScopeDisplay(scope model.AutomationScope) string {
	scopeType := strings.TrimSpace(scope.Type)
	scopeID := strings.TrimSpace(scope.ID)
	switch {
	case scopeType == "" && scopeID == "":
		return "-"
	case scopeID == "":
		return scopeType
	default:
		return scopeType + ":" + scopeID
	}
}

func automationActionTypes(rules []model.AutomationRule) string {
	if len(rules) == 0 {
		return "-"
	}
	values := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		value := strings.TrimSpace(rule.Action.Type)
		if value != "" {
			values[value] = struct{}{}
		}
	}
	if len(values) == 0 {
		return "-"
	}
	sorted := make([]string, 0, len(values))
	for value := range values {
		sorted = append(sorted, value)
	}
	sort.Strings(sorted)
	return strings.Join(sorted, ",")
}

func automationStatusCodesDisplay(values []int) string {
	if len(values) == 0 {
		return "-"
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, strconv.Itoa(value))
	}
	return strings.Join(out, ",")
}
