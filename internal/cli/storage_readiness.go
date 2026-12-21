package cli

import (
	"fmt"
	"strings"
	"time"

	sc "fugue/internal/storagecapacity"
	"github.com/spf13/cobra"
)

func (c *CLI) newStorageReadinessCommand() *cobra.Command {
	var require string
	cmd := &cobra.Command{
		Use:   "readiness RUNTIME_ID",
		Short: "Check the effective storage policy and placement limits without changing allocations",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(_ *cobra.Command, args []string, client *Client) error {
			runtime := strings.TrimSpace(args[0])
			if runtime == "" || runtime == "." || runtime == ".." || strings.Contains(runtime, "/") {
				return fmt.Errorf("a runtime ID is required")
			}
			switch require {
			case "", "volume_node", "account_node", "cross_node":
			default:
				return fmt.Errorf("invalid --require-placement, expected volume_node, account_node or cross_node")
			}
			review, err := doOpenAPI[sc.PolicyReview](client, opAdminGetStoragePolicy, nil, runtime)
			if err != nil {
				return err
			}
			p := review.Current
			if p.Runtime != runtime || p.Validate() != nil || review.Proposed != nil || review.EvaluatedAt.IsZero() ||
				review.Placement != p.PlacementScope() || review.Blockers == nil || review.Ready < 0 || review.Ready > review.Registered {
				return fmt.Errorf("storage policy response has incomplete or conflicting readiness evidence")
			}
			// Avoid putting workspace IDs, exception lists or node identities
			// in fleet checks. All admission decisions come from the server.
			if c.wantsJSON() {
				if err := c.writeJSON(map[string]any{
					"runtime_id": runtime, "revision": p.Revision, "stage": p.Stage, "contract_eligibility": p.Contract,
					"rollout_percent": p.Percent, "pilot": p.Include != nil, "freeze_new_allocations": p.Freeze,
					"registered_pools": review.Registered, "ready_pools": review.Ready, "eligible_tenants": review.Eligible,
					"placement_scope": review.Placement, "admission_blockers": review.Blockers, "evaluated_at": review.EvaluatedAt,
				}); err != nil {
					return err
				}
			} else {
				fmt.Fprintf(c.stdout, "%s  revision %d  %s  %s  placement %s\n%d/%d pools ready, %d workspaces eligible at %s\n",
					runtime, p.Revision, p.Stage, p.Contract, review.Placement, review.Ready, review.Registered, review.Eligible, review.EvaluatedAt.UTC().Format(time.RFC3339))
				for _, blocker := range review.Blockers {
					fmt.Fprintf(c.stdout, "%s  %s  %s\n", blocker.Code, blocker.Reason, blocker.NextAction)
				}
			}
			ready := p.AdmitsNew() && review.Ready > 0 && review.Eligible > 0 && len(review.Blockers) == 0
			if require != "" && (!ready || review.Placement != require) {
				return fmt.Errorf("storage admission for %s is unavailable (current placement %s)", require, review.Placement)
			}
			return nil
		}),
	}
	cmd.Flags().StringVar(&require, "require-placement", "", "Fail unless the active policy admits new assignments with the requested placement (volume_node, account_node, cross_node)")
	return cmd
}
