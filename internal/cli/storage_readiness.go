package cli

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	sc "fugue/internal/storagecapacity"
	"github.com/spf13/cobra"
)

func (c *CLI) newStorageReadinessCommand() *cobra.Command {
	var require, node, pilot string
	var requireDefault bool
	cmd := &cobra.Command{
		Use:   "readiness RUNTIME_ID",
		Short: "Check the effective storage policy and placement limits without changing allocations",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			runtime := strings.TrimSpace(args[0])
			if runtime == "" || runtime == "." || runtime == ".." || strings.Contains(runtime, "/") {
				return fmt.Errorf("a runtime ID is required")
			}
			if requireDefault && node == "" {
				return fmt.Errorf("--require-elastic-default requires --node to verify the quota class and local pool")
			}
			if cmd.Flags().Changed("require-root-pilot") && (strings.TrimSpace(pilot) == "" || node == "" || requireDefault) {
				return fmt.Errorf("--require-root-pilot requires a workspace ID and --node, without --require-elastic-default")
			}
			if node != "" {
				if require != "" {
					return fmt.Errorf("--node returns evidence for a specific device, omit --require-placement")
				}
				q := url.Values{"node_name": {node}, "runtime_id": {runtime}}
				out, err := doOpenAPIQuery[json.RawMessage](client, opAdminGetElasticReadiness, q, nil)
				if err != nil {
					return err
				}
				var evidence nodeReadiness
				if json.Unmarshal(out, &evidence) != nil || evidence.Node != node || evidence.Runtime != runtime || evidence.At.IsZero() {
					return fmt.Errorf("inconsistent storage observation")
				}
				if err := c.writeJSON(out); err != nil {
					return err
				}
				if requireDefault {
					return evidence.requireElasticDefault()
				}
				if pilot != "" {
					return evidence.requireElastic(pilot)
				}
				return nil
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
	cmd.Flags().StringVar(&node, "node", "", "Inspect local quota and Longhorn capacity evidence for a cluster node")
	cmd.Flags().BoolVar(&requireDefault, "require-elastic-default", false, "Require automatic elastic selection for all eligible new single-writer volumes and a verified local quota pool on --node")
	cmd.Flags().StringVar(&pilot, "require-root-pilot", "", "Require a single-workspace default on this node's verified root directory pool (workspace ID)")
	cmd.Flags().StringVar(&require, "require-placement", "", "Fail unless the active policy admits new assignments with the requested placement (volume_node, account_node, cross_node)")
	return cmd
}

// Keep the original JSON for the caller. The server evaluates allocation
// pressure and device attachment, which are not public fields on a pool.
type nodeReadiness struct {
	Runtime    string          `json:"runtime_id"`
	Node       string          `json:"node_name"`
	UID        string          `json:"node_uid"`
	At         time.Time       `json:"observed_at"`
	Policy     sc.PolicyReview `json:"policy"`
	QuotaClass bool            `json:"quota_class_verified"`
	Local      []sc.NodePool   `json:"local_pools"`
	Blockers   []sc.Blocker    `json:"blockers"`
}

func (n nodeReadiness) requireElasticDefault() error {
	return n.requireElastic("")
}

func (n nodeReadiness) requireElastic(workspace string) error {
	r := n.Policy
	p := r.Current
	if p.Runtime != n.Runtime || p.Revision < 1 || p.Validate() != nil || r.Proposed != nil || r.EvaluatedAt.IsZero() ||
		p.Contract != "shared_ceiling" || r.Placement != p.PlacementScope() || p.Stage != "default" || p.Freeze {
		return fmt.Errorf("runtime %s has no verified elastic default", n.Runtime)
	}
	if workspace == "" && (p.Percent != 100 || p.Include != nil || len(p.Exclude) != 0) {
		return fmt.Errorf("runtime %s does not default all eligible new volumes to elastic capacity", n.Runtime)
	}
	if workspace != "" && (p.RootNodeUID == "" || p.RootNodeUID != n.UID || !p.Eligible(workspace) || r.Ready != 1 || r.Eligible != 1) {
		return fmt.Errorf("root directory pilot does not match this node and workspace")
	}
	if r.Eligible < 1 || r.Ready < 1 || r.Ready > r.Registered || r.Blockers == nil || len(r.Blockers) != 0 ||
		!n.QuotaClass || n.UID == "" || n.Blockers == nil || len(n.Blockers) != 0 {
		return fmt.Errorf("elastic storage admission on node %s is blocked or unverified", n.Node)
	}
	for _, pool := range n.Local {
		d := pool.Device
		if pool.ID != "" && pool.State == "ready" && d.Runtime == n.Runtime && d.Node == n.Node && d.NodeUID == n.UID {
			if workspace == "" && d.Root == nil {
				return nil
			}
			if workspace == "" && d.Root != nil && d.Root.Sharing != nil && d.NodeUID == p.RootNodeUID && pool.Fingerprint == sc.Digest(d) {
				// Attached is intentionally server-only. The server has
				// already checked it for this exact single ready node.
				if r.Ready != 1 || len(pool.Blockers) != 0 || r.Eligible == 0 {
					continue
				}
				pool.Attached = true
				if pool.CheckNewOrder(p, p.Startup, n.At) == nil {
					return nil
				}
			}
			if workspace != "" && d.Root != nil && d.Supports(p) && pool.ValidateLimits() == nil &&
				pool.Count == 0 && pool.Logical == 0 && pool.Snapshot != nil && pool.Snapshot.Root != nil &&
				pool.Fingerprint == sc.Digest(d) && pool.Snapshot.Validate(pool.LegacyPolicy(), n.At) == nil && pool.CanGrow(p.Startup) == nil {
				return nil
			}
		}
	}
	return fmt.Errorf("no ready elastic pool for runtime %s on the observed node %s", n.Runtime, n.Node)
}

func (c *CLI) newStorageAdoptionPreviewCommand() *cobra.Command {
	var pool, service, systemID string
	var peak int64
	cmd := &cobra.Command{Use: "adoption-preview APP_ID", Short: "Inspect the original claim and quote an offline elastic copy without modifying the application", Args: cobra.ExactArgs(1), RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
		id := strings.TrimSpace(args[0])
		if id == "" || id == "." || id == ".." || strings.Contains(id, "/") {
			return fmt.Errorf("a single app ID is required")
		}
		q := url.Values{}
		if service != "" {
			q.Set("postgres_service_id", service)
		}
		if systemID != "" {
			if service == "" || !sc.ValidPostgresID(systemID) {
				return fmt.Errorf("a valid system ID and service ID are required together")
			}
			q.Set("postgres_system_id", systemID)
		}
		if pool != "" {
			q.Set("target_pool_id", pool)
		}
		if cmd.Flags().Changed("copy-peak-bytes") {
			if peak < sc.BlockUnit || peak > sc.MaxCapacity {
				return fmt.Errorf("invalid copy peak")
			}
			q.Set("copy_peak_bytes", strconv.FormatInt(peak, 10))
		}
		v, err := doOpenAPIQuery[sc.AdoptionPlan](client, opAdminPreviewStorageAdoption, q, nil, id)
		if err != nil {
			return err
		}
		if v.App != id || v.Source.ServiceID != service || v.At.IsZero() || !v.Retain || v.Pool != pool || v.Executable && (v.Source.SystemID != systemID || v.Digest == "" || len(v.Blockers) != 0 || !v.Source.Retained().Valid()) {
			return fmt.Errorf("inconsistent migration preview")
		}
		return c.writeJSON(v)
	})}
	cmd.Flags().StringVar(&systemID, "postgres-system-id", "", "System identifier recorded before hibernation")
	cmd.Flags().StringVar(&service, "postgres-service-id", "", "Bound PostgreSQL service instead of the application claim")
	cmd.Flags().StringVar(&pool, "target-pool-id", "", "Exact approved V2 pool on the same node")
	cmd.Flags().Int64Var(&peak, "copy-peak-bytes", 0, "Reviewed copy peak including metadata and growth")
	return cmd
}

func (c *CLI) newStorageAdoptionApplyCommand() *cobra.Command {
	var input sc.AdoptionConfirmation
	var key, expected, end string
	var wait bool
	cmd := &cobra.Command{Use: "adoption-apply APP_ID", Short: "Adopt an offline local workspace or PostgreSQL primary and retain the source", Args: cobra.ExactArgs(1), RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
		id := strings.TrimSpace(args[0])
		if id == "" || id == "." || id == ".." || strings.Contains(id, "/") {
			return fmt.Errorf("a single app ID is required")
		}
		if b, err := hex.DecodeString(expected); err != nil || len(b) != 32 || strings.ToLower(expected) != expected || strings.TrimSpace(key) == "" || len(key) > 200 {
			return fmt.Errorf("--expect from the stopped plan and a unique --idempotency-key are required")
		}
		d, err := time.Parse(time.RFC3339, end)
		if err != nil {
			return fmt.Errorf("--maintenance-ends-at must be RFC3339")
		}
		input.End = d.UTC()
		if err = input.Validate(time.Now()); err != nil {
			return err
		}
		return c.postStorageOperation(cmd, client, opAdminExecuteStorageAdoption.buildPath(id), id, expected, key, input, wait)
	})}
	f := cmd.Flags()
	f.StringVar(&input.SystemID, "postgres-system-id", "", "System identifier from the reviewed PostgreSQL plan")
	f.StringVar(&input.ServiceID, "postgres-service-id", "", "Exact service ID from the database preview")
	f.BoolVar(&input.Resume, "resume-database", false, "Start the verified destination primary while keeping the consumer stopped")
	f.StringVar(&expected, "expect", "", "Stopped spec hash from adoption-preview")
	f.StringVar(&key, "idempotency-key", "", "Stable identifier for this reviewed operation")
	f.StringVar(&input.Digest, "plan-digest", "", "Digest from the stopped preview")
	f.StringVar(&input.Pool, "target-pool-id", "", "Reviewed same-node pool")
	f.Int64Var(&input.Peak, "copy-peak-bytes", 0, "Reviewed copy peak in bytes")
	f.StringVar(&input.Recovery, "recovery-evidence", "", "Recovery drill reference")
	f.StringVar(&input.Cost, "zero-cost-evidence", "", "Zero-cost review reference")
	f.StringVar(&input.Isolation, "isolation-evidence", "", "Stopped writer verification reference")
	f.StringVar(&end, "maintenance-ends-at", "", "End of approved maintenance window (RFC3339)")
	f.BoolVar(&input.Downtime, "allow-downtime", false, "Confirm offline maintenance")
	f.BoolVar(&input.Retain, "retain-source", false, "Protect and keep the original PV")
	f.BoolVar(&wait, "wait", false, "Wait for the operation to finish")
	return cmd
}
