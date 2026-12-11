package cli

import (
	"fmt"
	"fugue/internal/model"
	"github.com/spf13/cobra"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

func (c *CLI) newAdminEdgeCommand() *cobra.Command {
	return newGroupCmd("edge",
		"Manage edge data-plane canary policy", nil, c.newAdminEdgeRoutePolicyCommand(),
		c.newAdminEdgeRouteCheckCommand(),
		c.newAdminEdgeCacheCheckCommand(),
		c.newAdminEdgeQualityShadowCommand(),
		c.newAdminEdgeBusinessExplorationCommand(),
		c.newAdminEdgeQualityProbeCommand(),
		c.newAdminEdgeQualityMeasureCommand(),
		c.newAdminEdgeNodesCommand(),
		c.newAdminEdgeReleaseEvidenceCommand())
}

func (c *CLI) newAdminEdgeReleaseEvidenceCommand() *cobra.Command {
	opts := struct{ Window string }{Window: "5m"}
	cmd := &cobra.Command{
		Use:   "release-evidence <release-epoch>",
		Short: "Inspect typed, fail-closed platform release evidence",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			evidence, err := client.GetPlatformReleaseEvidence(args[0], opts.Window)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(evidence)
			}
			_, err = fmt.Fprintf(c.stdout, "status=%s release_epoch=%s bundle=%s phase=%s evidence=%s reason=%s\n", evidence.Status, evidence.ReleaseEpoch, evidence.BundleVersion, evidence.ActivationPhase, evidence.EvidenceDigest, evidence.Reason)
			return err
		}),
	}
	cmd.Flags().StringVar(&opts.Window, "window", opts.Window, "Bounded request evidence window from 1m through 30m")
	return cmd
}

func (c *CLI) newAdminEdgeRouteCheckCommand() *cobra.Command {
	return newClientOneArgCmd(c, "route-check <hostname>", "Explain edge readiness for a hostname", nil, cobra.ExactArgs(1), false, (*Client).ExplainRoute, "explain", writeRouteExplain)
}

func (c *CLI) newAdminEdgeNodesCommand() *cobra.Command {
	return newGroupCmd("nodes",
		"Inspect registered edge nodes", []string{"node"},
		c.newAdminEdgeNodesListCommand(),
		c.newAdminEdgeNodesGetCommand(),
		c.newAdminEdgeNodesQualityCommand(),
		c.newAdminEdgeNodesTokenCommand(),
		c.newAdminEdgeNodesDesiredStateCommand(),
		c.newAdminEdgeNodesProbeCommand(),
		c.newAdminEdgeNodesCanaryCommand(),
		c.newAdminEdgeNodesDrainCommand(),
		c.newAdminEdgeNodesUndrainCommand())
}

func (c *CLI) newAdminEdgeNodesListCommand() *cobra.Command {
	opts := struct {
		EdgeGroupID string
	}{}
	cmd := &cobra.Command{
		Use:     "ls",
		Aliases: []string{"list"},
		Short:   "List registered edge nodes",
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.ListEdgeNodes(opts.EdgeGroupID)
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writeEdgeGroupTable(c.stdout, response.Groups); err != nil {
				return err
			}
			if len(response.Nodes) == 0 {
				return nil
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return writeEdgeNodeTable(c.stdout, response.Nodes)
		}),
	}
	cmd.Flags().StringVar(&opts.EdgeGroupID, "edge-group", "", "Only show nodes in this edge group")
	return cmd
}

func (c *CLI) newAdminEdgeNodesGetCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "get <edge-id>",
		Aliases: []string{"show"},
		Short:   "Show one registered edge node",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.GetEdgeNode(args[0])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writeEdgeNode(c.stdout, response.Node); err != nil {
				return err
			}
			if _, err := fmt.Fprintln(c.stdout); err != nil {
				return err
			}
			return writeEdgeGroup(c.stdout, response.Group)
		}),
	}
}

func (c *CLI) newAdminEdgeNodesQualityCommand() *cobra.Command {
	opts := struct {
		Since string
	}{
		Since: "24h",
	}
	cmd := &cobra.Command{
		Use:   "quality <edge-id>",
		Short: "Show per-node edge quality metrics",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.GetEdgeNodeQuality(args[0], opts.Since)
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeEdgeNodeQuality(c.stdout, response) })
		}),
	}
	cmd.Flags().StringVar(&opts.Since, "since", opts.Since, "Quality window as a duration such as 24h or an RFC3339 timestamp")
	return cmd
}

func (c *CLI) newAdminEdgeNodesTokenCommand() *cobra.Command {
	opts := createEdgeNodeTokenRequest{}
	cmd := &cobra.Command{
		Use:   "token <edge-id>",
		Short: "Create or rotate an edge-scoped token",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if strings.TrimSpace(opts.EdgeGroupID) == "" {
				return fmt.Errorf("--edge-group is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			response, err := doOpenAPI[createEdgeNodeTokenResponse](client, opCreateEdgeNodeToken, opts, args[0])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writeEdgeNode(c.stdout, response.Node); err != nil {
				return err
			}
			_, err = fmt.Fprintf(c.stdout, "token=%s\n", response.Token)
			return err
		},
	}
	cmd.Flags().StringVar(&opts.EdgeGroupID, "edge-group", "", "Edge group this node token is allowed to serve")
	cmd.Flags().StringVar(&opts.WorkloadMode, "workload-mode", "", "Workload mode for the edge node: static or dynamic")
	cmd.Flags().StringVar(&opts.CanaryState, "canary-state", "", "Initial canary state: joined, warming, probing, canary, active, or drained")
	cmd.Flags().IntVar(&opts.CanaryWeight, "canary-weight", 0, "Initial canary weight")
	cmd.Flags().StringVar(&opts.Region, "region", "", "Region metadata for the edge node")
	cmd.Flags().StringVar(&opts.Country, "country", "", "Country metadata for the edge node")
	cmd.Flags().StringVar(&opts.PublicHostname, "public-hostname", "", "Public hostname for the edge node")
	cmd.Flags().StringVar(&opts.PublicIPv4, "public-ipv4", "", "Public IPv4 for the edge node")
	cmd.Flags().StringVar(&opts.PublicIPv6, "public-ipv6", "", "Public IPv6 for the edge node")
	cmd.Flags().StringVar(&opts.MeshIP, "mesh-ip", "", "Private mesh IP for the edge node")
	cmd.Flags().BoolVar(&opts.Draining, "draining", false, "Create the node in draining mode")
	return cmd
}

func (c *CLI) newAdminEdgeNodesDesiredStateCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "desired-state <edge-id>",
		Short: "Show control-plane desired state for one edge node",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.GetAdminEdgeNodeDesiredState(args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeEdgeNodeDesiredState(c.stdout, response.DesiredState) })
		}),
	}
}

func (c *CLI) newAdminEdgeNodesProbeCommand() *cobra.Command {
	return newClientOneArgCmd(c, "probe <edge-id>", "Probe public 80/443 reachability for one edge node", nil, cobra.ExactArgs(1), false, (*Client).ProbeEdgeNode, "", writeEdgeNodeControlResult)
}

func (c *CLI) newAdminEdgeNodesCanaryCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "canary", Short: "Manage edge node canary state"}
	opts := setEdgeNodeCanaryRequest{State: model.EdgeCanaryStateCanary, Weight: 1}
	setCmd := &cobra.Command{
		Use:   "set <edge-id>",
		Short: "Set one edge node canary state and weight",
		Args:  cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := doOpenAPI[edgeNodeControlResponse](client, opAdminSetEdgeNodeCanary, opts, args[0])
			if err != nil {
				return err
			}
			return c.renderJSONOr(response, func() error { return writeEdgeNodeControlResult(c.stdout, response) })
		}),
	}
	setCmd.Flags().StringVar(&opts.State, "state", opts.State, "Canary state: canary, active, or drained")
	setCmd.Flags().IntVar(&opts.Weight, "weight", opts.Weight, "Canary answer weight; canary state is capped by the control plane")
	cmd.AddCommand(setCmd)
	return cmd
}

func (c *CLI) newAdminEdgeNodesDrainCommand() *cobra.Command {
	return newClientOneArgCmd(c, "drain <edge-id>", "Drain one edge node from DNS answers", nil, cobra.ExactArgs(1), false, (*Client).DrainEdgeNode, "", writeEdgeNodeControlResult)
}

func (c *CLI) newAdminEdgeNodesUndrainCommand() *cobra.Command {
	return newClientOneArgCmd(c, "undrain <edge-id>", "Return one drained edge node to canary eligibility", nil, cobra.ExactArgs(1), false, (*Client).UndrainEdgeNode, "", writeEdgeNodeControlResult)
}

func (c *CLI) newAdminEdgeRoutePolicyCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "route-policy",
		Short: "Manage hostname opt-in for regional edge routing",
		Long: strings.TrimSpace(`
Edge route policies are a platform-admin override. Generated platform hostnames
use the nearest healthy non-excluded edge group by default. Policies can pin a
hostname to one edge group, opt it into edge routing, or exclude specific edge
nodes and edge groups from serving that hostname.
`),
	}
	cmd.AddCommand(
		c.newAdminEdgeRoutePolicyListCommand(),
		c.newAdminEdgeRoutePolicyShowCommand(),
		c.newAdminEdgeRoutePolicySetCommand(),
		c.newAdminEdgeRoutePolicyExcludeEdgeCommand(),
		c.newAdminEdgeRoutePolicyAllowEdgeCommand(),
		c.newAdminEdgeRoutePolicyExcludeEdgeGroupCommand(),
		c.newAdminEdgeRoutePolicyAllowEdgeGroupCommand(),
		c.newAdminEdgeRoutePolicyDeleteCommand(),
	)
	return cmd
}

func (c *CLI) newAdminEdgeRoutePolicyListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List configured edge route policies", []string{"list"}, nil, (*Client).ListEdgeRoutePolicies, "policies", writeEdgeRoutePolicyTable)
}

func (c *CLI) newAdminEdgeRoutePolicyShowCommand() *cobra.Command {
	return newClientOneArgCmd(c, "show <hostname>", "Show one hostname edge route policy", []string{"get", "status"}, cobra.ExactArgs(1), false, (*Client).GetEdgeRoutePolicy, "policy", writeEdgeRoutePolicy)
}

func (c *CLI) newAdminEdgeRoutePolicySetCommand() *cobra.Command {
	opts := struct {
		EdgeGroupID     string
		RoutePolicy     string
		MinHealthyEdges int
	}{}
	cmd := &cobra.Command{
		Use:   "set <hostname>",
		Short: "Opt a hostname into one regional edge group",
		Args:  cobra.ExactArgs(1),
		Example: strings.TrimSpace(`
  fugue admin edge route-policy set app-canary.fugue.pro --edge-group edge-group-country-us --policy edge_canary
  fugue admin edge route-policy set app-canary.fugue.pro --edge-group edge-group-country-us --policy edge_enabled
`),
		RunE: func(cmd *cobra.Command, args []string) error {
			policy := model.NormalizeEdgeRoutePolicy(opts.RoutePolicy)
			if policy == "" || policy == model.EdgeRoutePolicyRouteAOnly {
				return fmt.Errorf("--policy must be edge_canary or edge_enabled")
			}
			if strings.TrimSpace(opts.EdgeGroupID) == "" {
				return fmt.Errorf("--edge-group is required")
			}
			client, err := c.newClient()
			if err != nil {
				return err
			}
			updated, err := client.PutEdgeRoutePolicyUpdate(args[0], edgeRoutePolicyUpdate{EdgeGroupID: opts.EdgeGroupID, RoutePolicy: policy, MinHealthyEdgeNodes: opts.MinHealthyEdges})
			if err != nil {
				return err
			}
			return c.renderJSONOr(map[string]any{"policy": updated}, func() error { return writeEdgeRoutePolicy(c.stdout, updated) })
		},
	}
	cmd.Flags().StringVar(&opts.EdgeGroupID, "edge-group", "", "Edge group allowed to serve this hostname")
	cmd.Flags().StringVar(&opts.RoutePolicy, "policy", model.EdgeRoutePolicyCanary, "Policy to apply: edge_canary or edge_enabled")
	cmd.Flags().IntVar(&opts.MinHealthyEdges, "min-healthy-edges", 0, "Minimum healthy edge nodes expected for this hostname; defaults to platform policy")
	return cmd
}

func (c *CLI) newAdminEdgeRoutePolicyExcludeEdgeCommand() *cobra.Command {
	opts := struct {
		EdgeID          string
		Reason          string
		TTL             string
		MinHealthyEdges int
	}{}
	cmd := &cobra.Command{
		Use:   "exclude-edge <hostname>",
		Short: "Exclude one edge node from serving a hostname",
		Args:  cobra.ExactArgs(1),
		Example: strings.TrimSpace(`
  fugue admin edge route-policy exclude-edge api.example.com --edge vps-84c8f0a9 --reason slow-upload --ttl 6h
`),
		RunE: func(cmd *cobra.Command, args []string) error {
			edgeID := normalizeEdgeRoutePolicyCLIID(opts.EdgeID)
			if edgeID == "" {
				return fmt.Errorf("--edge is required")
			}
			expiresAt, err := parseEdgeRoutePolicyTTL(opts.TTL)
			if err != nil {
				return err
			}
			result, err := c.mutateEdgeRoutePolicyExclusions(args[0], true, func(policy *model.EdgeRoutePolicy) {
				policy.ExcludedEdgeIDs = addEdgeRoutePolicyListValue(policy.ExcludedEdgeIDs, edgeID)
				if strings.TrimSpace(opts.Reason) != "" {
					policy.ExclusionReason = strings.TrimSpace(opts.Reason)
				}
				if expiresAt != nil {
					policy.ExclusionExpiresAt = expiresAt
				}
				if opts.MinHealthyEdges > 0 {
					policy.MinHealthyEdgeNodes = opts.MinHealthyEdges
				}
			})
			if err != nil {
				return err
			}
			return c.renderJSONOr(result, func() error { return writeEdgeRoutePolicyMutation(c.stdout, result) })
		},
	}
	cmd.Flags().StringVar(&opts.EdgeID, "edge", "", "Edge node ID to exclude")
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Reason recorded on the exclusion policy")
	cmd.Flags().StringVar(&opts.TTL, "ttl", "", "Optional exclusion TTL such as 30m, 6h, or 168h")
	cmd.Flags().IntVar(&opts.MinHealthyEdges, "min-healthy-edges", 0, "Minimum healthy edge nodes expected after this exclusion")
	return cmd
}

func (c *CLI) newAdminEdgeRoutePolicyAllowEdgeCommand() *cobra.Command {
	opts := struct {
		EdgeID string
	}{}
	cmd := &cobra.Command{
		Use:   "allow-edge <hostname>",
		Short: "Remove one edge node exclusion from a hostname",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			edgeID := normalizeEdgeRoutePolicyCLIID(opts.EdgeID)
			if edgeID == "" {
				return fmt.Errorf("--edge is required")
			}
			result, err := c.mutateEdgeRoutePolicyExclusions(args[0], false, func(policy *model.EdgeRoutePolicy) {
				policy.ExcludedEdgeIDs = removeEdgeRoutePolicyListValue(policy.ExcludedEdgeIDs, edgeID)
			})
			if err != nil {
				return err
			}
			return c.renderJSONOr(result, func() error { return writeEdgeRoutePolicyMutation(c.stdout, result) })
		},
	}
	cmd.Flags().StringVar(&opts.EdgeID, "edge", "", "Edge node ID to allow again")
	return cmd
}

func (c *CLI) newAdminEdgeRoutePolicyExcludeEdgeGroupCommand() *cobra.Command {
	opts := struct {
		EdgeGroupID     string
		Reason          string
		TTL             string
		MinHealthyEdges int
	}{}
	cmd := &cobra.Command{
		Use:   "exclude-edge-group <hostname>",
		Short: "Exclude one edge group from serving a hostname",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			edgeGroupID := normalizeEdgeRoutePolicyCLIID(opts.EdgeGroupID)
			if edgeGroupID == "" {
				return fmt.Errorf("--edge-group is required")
			}
			expiresAt, err := parseEdgeRoutePolicyTTL(opts.TTL)
			if err != nil {
				return err
			}
			result, err := c.mutateEdgeRoutePolicyExclusions(args[0], true, func(policy *model.EdgeRoutePolicy) {
				policy.ExcludedEdgeGroupIDs = addEdgeRoutePolicyListValue(policy.ExcludedEdgeGroupIDs, edgeGroupID)
				if strings.TrimSpace(opts.Reason) != "" {
					policy.ExclusionReason = strings.TrimSpace(opts.Reason)
				}
				if expiresAt != nil {
					policy.ExclusionExpiresAt = expiresAt
				}
				if opts.MinHealthyEdges > 0 {
					policy.MinHealthyEdgeNodes = opts.MinHealthyEdges
				}
			})
			if err != nil {
				return err
			}
			return c.renderJSONOr(result, func() error { return writeEdgeRoutePolicyMutation(c.stdout, result) })
		},
	}
	cmd.Flags().StringVar(&opts.EdgeGroupID, "edge-group", "", "Edge group ID to exclude")
	cmd.Flags().StringVar(&opts.Reason, "reason", "", "Reason recorded on the exclusion policy")
	cmd.Flags().StringVar(&opts.TTL, "ttl", "", "Optional exclusion TTL such as 30m, 6h, or 168h")
	cmd.Flags().IntVar(&opts.MinHealthyEdges, "min-healthy-edges", 0, "Minimum healthy edge nodes expected after this exclusion")
	return cmd
}

func (c *CLI) newAdminEdgeRoutePolicyAllowEdgeGroupCommand() *cobra.Command {
	opts := struct {
		EdgeGroupID string
	}{}
	cmd := &cobra.Command{
		Use:   "allow-edge-group <hostname>",
		Short: "Remove one edge group exclusion from a hostname",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			edgeGroupID := normalizeEdgeRoutePolicyCLIID(opts.EdgeGroupID)
			if edgeGroupID == "" {
				return fmt.Errorf("--edge-group is required")
			}
			result, err := c.mutateEdgeRoutePolicyExclusions(args[0], false, func(policy *model.EdgeRoutePolicy) {
				policy.ExcludedEdgeGroupIDs = removeEdgeRoutePolicyListValue(policy.ExcludedEdgeGroupIDs, edgeGroupID)
			})
			if err != nil {
				return err
			}
			return c.renderJSONOr(result, func() error { return writeEdgeRoutePolicyMutation(c.stdout, result) })
		},
	}
	cmd.Flags().StringVar(&opts.EdgeGroupID, "edge-group", "", "Edge group ID to allow again")
	return cmd
}

func (c *CLI) newAdminEdgeRoutePolicyDeleteCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "delete <hostname>",
		Aliases: []string{"rm", "remove", "disable"},
		Short:   "Remove a hostname edge opt-in policy",
		Args:    cobra.ExactArgs(1),
		RunE: c.runWithClient(func(cmd *cobra.Command, args []string, client *Client) error {
			response, err := client.DeleteEdgeRoutePolicy(args[0])
			if err != nil {
				return err
			}
			if c.wantsJSON() {
				return c.writeJSON(response)
			}
			if err := writeEdgeRoutePolicy(c.stdout, response.Policy); err != nil {
				return err
			}
			_, err = fmt.Fprintf(c.stdout, "deleted=%t\n", response.Deleted)
			return err
		}),
	}
}

type edgeRoutePolicyMutationResult struct {
	Policy        model.EdgeRoutePolicy            `json:"policy"`
	Deleted       bool                             `json:"deleted,omitempty"`
	TrafficSafety *model.ServiceTrafficSafetyState `json:"traffic_safety,omitempty"`
}

func (c *CLI) mutateEdgeRoutePolicyExclusions(hostname string, createIfMissing bool, mutate func(*model.EdgeRoutePolicy)) (edgeRoutePolicyMutationResult, error) {
	client, err := c.newClient()
	if err != nil {
		return edgeRoutePolicyMutationResult{}, err
	}
	policy, err := client.GetEdgeRoutePolicy(hostname)
	if err != nil {
		apiErr, ok := err.(*apiServerError)
		if !ok || apiErr.StatusCode != http.StatusNotFound || !createIfMissing {
			return edgeRoutePolicyMutationResult{}, err
		}
		policy = model.EdgeRoutePolicy{Hostname: strings.TrimSpace(hostname), RoutePolicy: model.EdgeRoutePolicyEnabled}
	}
	if policy.RoutePolicy == "" {
		policy.RoutePolicy = model.EdgeRoutePolicyEnabled
	}
	if model.NormalizeEdgeRoutePolicy(policy.RoutePolicy) == model.EdgeRoutePolicyRouteAOnly {
		return edgeRoutePolicyMutationResult{}, fmt.Errorf("hostname is route_a_only; enable edge routing before excluding individual edges")
	}
	mutate(&policy)
	policy.ExcludedEdgeIDs = normalizeEdgeRoutePolicyCLIList(policy.ExcludedEdgeIDs)
	policy.ExcludedEdgeGroupIDs = normalizeEdgeRoutePolicyCLIList(policy.ExcludedEdgeGroupIDs)
	if (len(policy.ExcludedEdgeIDs) > 0 || len(policy.ExcludedEdgeGroupIDs) > 0) && strings.TrimSpace(policy.ExclusionReason) == "" {
		return edgeRoutePolicyMutationResult{}, fmt.Errorf("--reason is required while an edge exclusion is configured")
	}
	if len(policy.ExcludedEdgeIDs) == 0 && len(policy.ExcludedEdgeGroupIDs) == 0 {
		policy.ExclusionReason = ""
		policy.ExclusionExpiresAt = nil
		if strings.TrimSpace(policy.EdgeGroupID) == "" {
			response, err := client.DeleteEdgeRoutePolicy(hostname)
			if err != nil {
				return edgeRoutePolicyMutationResult{}, err
			}
			return edgeRoutePolicyMutationResult{Policy: response.Policy, Deleted: response.Deleted}, nil
		}
	}
	updated, err := client.PutEdgeRoutePolicyUpdate(hostname, edgeRoutePolicyUpdate{
		EdgeGroupID:                 policy.EdgeGroupID,
		ExcludedEdgeIDs:             policy.ExcludedEdgeIDs,
		ExcludedEdgeGroupIDs:        policy.ExcludedEdgeGroupIDs,
		ExclusionReason:             policy.ExclusionReason,
		ExclusionExpiresAt:          policy.ExclusionExpiresAt,
		MinHealthyEdgeNodes:         policy.MinHealthyEdgeNodes,
		RoutePolicy:                 policy.RoutePolicy,
		ExpectedExclusionGeneration: policy.ExclusionGeneration,
		ExpectedExclusionFence:      policy.ExclusionFence,
	})
	if err != nil {
		return edgeRoutePolicyMutationResult{}, err
	}
	result := edgeRoutePolicyMutationResult{Policy: updated}
	if updated.MinHealthyEdgeNodes > 0 {
		if state, err := client.ExplainTrafficSafety(hostname, updated.MinHealthyEdgeNodes); err == nil {
			result.TrafficSafety = &state
		}
	}
	return result, nil
}

func parseEdgeRoutePolicyTTL(raw string) (*time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration <= 0 {
		return nil, fmt.Errorf("--ttl must be a positive duration such as 30m or 6h")
	}
	expiresAt := time.Now().UTC().Add(duration)
	return &expiresAt, nil
}

func addEdgeRoutePolicyListValue(values []string, value string) []string {
	value = normalizeEdgeRoutePolicyCLIID(value)
	if value == "" {
		return normalizeEdgeRoutePolicyCLIList(values)
	}
	for _, existing := range values {
		if normalizeEdgeRoutePolicyCLIID(existing) == value {
			return normalizeEdgeRoutePolicyCLIList(values)
		}
	}
	return normalizeEdgeRoutePolicyCLIList(append(append([]string(nil), values...), value))
}

func removeEdgeRoutePolicyListValue(values []string, value string) []string {
	value = normalizeEdgeRoutePolicyCLIID(value)
	if value == "" {
		return normalizeEdgeRoutePolicyCLIList(values)
	}
	out := make([]string, 0, len(values))
	for _, existing := range values {
		if normalizeEdgeRoutePolicyCLIID(existing) == value {
			continue
		}
		out = append(out, existing)
	}
	return normalizeEdgeRoutePolicyCLIList(out)
}

func normalizeEdgeRoutePolicyCLIList(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = normalizeEdgeRoutePolicyCLIID(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeEdgeRoutePolicyCLIID(value string) string {
	return strings.TrimSpace(strings.ToLower(value))
}

func writeEdgeRoutePolicyMutation(w io.Writer, result edgeRoutePolicyMutationResult) error {
	if err := writeEdgeRoutePolicy(w, result.Policy); err != nil {
		return err
	}
	if result.TrafficSafety != nil {
		if err := writeKVs(w, "traffic_safety", edgeRoutePolicyTrafficSafetyStatus(*result.TrafficSafety), "healthy_edges", fmt.Sprintf("%d/%d", result.TrafficSafety.HealthyEdgeCount, result.TrafficSafety.MinHealthyEdgeCount), "traffic_safety_blockers", stringsJoin(result.TrafficSafety.Blockers)); err != nil {
			return err
		}
	}
	if result.Deleted {
		_, err := fmt.Fprintln(w, "deleted=true")
		return err
	}
	return nil
}

func edgeRoutePolicyTrafficSafetyStatus(state model.ServiceTrafficSafetyState) string {
	if state.Pass {
		return "ok"
	}
	return "at_risk"
}

func writeEdgeRoutePolicy(w io.Writer, policy model.EdgeRoutePolicy) error {
	return writeKVs(w, "hostname", strings.TrimSpace(policy.Hostname), "app", strings.TrimSpace(policy.AppID), "tenant", strings.TrimSpace(policy.TenantID), "edge_group", strings.TrimSpace(policy.EdgeGroupID), "excluded_edges", strings.Join(policy.ExcludedEdgeIDs, ","), "excluded_edge_groups", strings.Join(policy.ExcludedEdgeGroupIDs, ","), "exclusion_reason", strings.TrimSpace(policy.ExclusionReason), "exclusion_expires", formatOptionalEdgeTime(policy.ExclusionExpiresAt), "exclusion_lifecycle", strings.TrimSpace(policy.ExclusionLifecycle), "exclusion_scope", strings.TrimSpace(policy.ExclusionScope), "exclusion_owner", strings.TrimSpace(policy.ExclusionOwnerDigest), "exclusion_generation", fmt.Sprintf("%d", policy.ExclusionGeneration), "exclusion_evidence_fresh", fmt.Sprintf("%t", policy.ExclusionEvidenceFresh), "exclusion_evidence_reason", strings.TrimSpace(policy.ExclusionEvidenceReason), "min_healthy_edges", fmt.Sprintf("%d", policy.MinHealthyEdgeNodes), "route_policy", strings.TrimSpace(policy.RoutePolicy), "enabled", fmt.Sprintf("%t", policy.Enabled), "updated", formatTime(policy.UpdatedAt))
}

func writeEdgeRoutePolicyTable(w io.Writer, policies []model.EdgeRoutePolicy) error {
	sorted := append([]model.EdgeRoutePolicy(nil), policies...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Hostname < sorted[j].Hostname
	})
	return writeTabTable(w,
		"HOSTNAME\tPOLICY\tLIFECYCLE\tEVIDENCE\tOWNER_DIGEST\tMIN_HEALTHY\tEDGE_GROUP\tEXCLUDED_EDGES\tEXCLUDED_GROUPS\tAPP\tENABLED\tUPDATED", func(tw *errWriter) {
			for _, policy := range sorted {
				tw.Printf("%s\t%s\t%s\t%t\t%s\t%d\t%s\t%s\t%s\t%s\t%t\t%s\n",
					strings.TrimSpace(policy.Hostname),
					strings.TrimSpace(policy.RoutePolicy),
					strings.TrimSpace(policy.ExclusionLifecycle),
					policy.ExclusionEvidenceFresh,
					strings.TrimSpace(policy.ExclusionOwnerDigest),
					policy.MinHealthyEdgeNodes,
					strings.TrimSpace(policy.EdgeGroupID),
					strings.Join(policy.ExcludedEdgeIDs, ","),
					strings.Join(policy.ExcludedEdgeGroupIDs, ","),
					strings.TrimSpace(policy.AppID),
					policy.Enabled,
					formatTime(policy.UpdatedAt))
			}
		})
}

func writeEdgeNode(w io.Writer, node model.EdgeNode) error {
	fields := []string{"edge_id", strings.TrimSpace(node.ID), "edge_group", strings.TrimSpace(node.EdgeGroupID), "workload_mode", cliEdgeNodeWorkloadMode(node), "canary_state", cliEdgeNodeCanaryState(node), "canary_weight", fmt.Sprintf("%d", cliEdgeNodeCanaryWeight(node)), "public_probe", cliEdgeNodePublicProbeStatus(node), "dns_eligible", fmt.Sprintf("%t", cliEdgeNodeDNSEligible(node)), "dns_gate_reason", cliEdgeNodeDNSGateReason(node), "status", strings.TrimSpace(node.Status), "healthy", fmt.Sprintf("%t", node.Healthy), "draining", fmt.Sprintf("%t", node.Draining), "region", strings.TrimSpace(node.Region), "country", strings.TrimSpace(node.Country), "public_ipv4", strings.TrimSpace(node.PublicIPv4), "public_ipv6", strings.TrimSpace(node.PublicIPv6), "mesh_ip", strings.TrimSpace(node.MeshIP), "route_bundle", strings.TrimSpace(node.RouteBundleVersion), "dns_bundle", strings.TrimSpace(node.DNSBundleVersion), "caddy_routes", fmt.Sprintf("%d", node.CaddyRouteCount), "caddy_applied", strings.TrimSpace(node.CaddyAppliedVersion), "cache_status", strings.TrimSpace(node.CacheStatus), "tls_status", strings.TrimSpace(node.TLSStatus), "tls_last_message", strings.TrimSpace(node.TLSLastMessage), "tls_ready", formatOptionalEdgeTime(node.TLSReadyAt), "last_seen", formatOptionalEdgeTime(node.LastSeenAt), "last_heartbeat", formatOptionalEdgeTime(node.LastHeartbeatAt), "updated", formatTime(node.UpdatedAt)}
	fields = append(fields, edgeNodeObservationFields(node.Observation)...)
	return writeKVs(w, fields...)
}

func writeEdgeNodeDesiredState(w io.Writer, state edgeNodeDesiredState) error {
	fields := []string{"edge_id", strings.TrimSpace(state.EdgeID), "edge_group", strings.TrimSpace(state.EdgeGroupID), "workload_mode", strings.TrimSpace(state.WorkloadMode), "canary_state", strings.TrimSpace(state.CanaryState), "canary_weight", fmt.Sprintf("%d", state.CanaryWeight), "public_probe", strings.TrimSpace(state.PublicProbeStatus), "dns_eligible", fmt.Sprintf("%t", state.DNSEligible), "draining", fmt.Sprintf("%t", state.Draining), "route_ready", fmt.Sprintf("%t", state.RouteReady), "tls_ready", fmt.Sprintf("%t", state.TLSReady), "token_prefix", strings.TrimSpace(state.TokenPrefix), "last_heartbeat", formatOptionalEdgeTime(state.LastHeartbeatAt)}
	fields = append(fields, edgeNodeObservationFields(state.Observation)...)
	return writeKVs(w, fields...)
}

// This is presentation only. Preserve the legacy admission field and display
// server-provided inventory, current signed exclusion, and recovery separately.
func edgeNodeObservationFields(o *model.EdgeNodeInventoryObservation) []string {
	if o == nil {
		return nil
	}
	fields := []string{"inventory_eligible", fmt.Sprintf("%t", o.Eligible), "inventory_reason", o.Reason, "inventory_heartbeat_fresh", fmt.Sprintf("%t", o.HeartbeatFresh)}
	if d := o.DNSAdmissionIntent; d != nil {
		fields = append(fields, "global_dns_intent", d.State, "global_dns_serving_evidence", d.ServingEvidence, "global_dns_reason", d.Reason, "recovery_state", d.RecoveryState, "recovery_last_attempt", formatOptionalEdgeTime(d.RecoveryLastProbeAt), "recovery_attempt_result", d.RecoveryLastResult, "recovery_last_success", formatOptionalEdgeTime(d.RecoveryLastSuccessAt))
		if d.RecoveryCapacityEvidenceDigest != "" && d.RecoveryLastSuccessAt != nil && d.RecoveryCapacityBytesPerSecond > 0 {
			fields = append(fields, "last_successful_capacity_sample_bytes_per_second", fmt.Sprintf("%.0f", d.RecoveryCapacityBytesPerSecond))
		}
	}
	return fields
}

func edgeNodeDNSTableFields(o *model.EdgeNodeInventoryObservation) (intent, evidence string) {
	if o == nil || o.DNSAdmissionIntent == nil {
		return "not_observed", "not_evaluated"
	}
	return o.DNSAdmissionIntent.State, o.DNSAdmissionIntent.ServingEvidence
}

func writeEdgeNodeControlResult(w io.Writer, response edgeNodeControlResponse) error {
	return writeOut(w, func(out *errWriter) {
		out.Do(writeEdgeNode(out, response.Node))
		out.Println()
		out.Do(writeEdgeNodeDesiredState(out, response.DesiredState))
	})
}

func writeEdgeNodeQuality(w io.Writer, response model.EdgeNodeQualityResponse) error {
	return writeOut(w, func(out *errWriter) {
		summary := response.Summary
		out.KVs("edge_id", strings.TrimSpace(summary.EdgeID), "edge_group", strings.TrimSpace(summary.EdgeGroupID), "status", strings.TrimSpace(response.Node.Status), "healthy", fmt.Sprintf("%t", response.Node.Healthy), "draining", fmt.Sprintf("%t", response.Node.Draining), "since", formatTime(summary.Since), "sample_records", fmt.Sprintf("%d", summary.SampleRecordCount), "requests", fmt.Sprintf("%d", summary.RequestCount), "errors", fmt.Sprintf("%d", summary.ErrorCount), "error_rate", formatEdgeNodeQualityRate(summary.ErrorRate), "avg_ttfb_ms", formatEdgeNodeQualityMetric(summary.AvgTTFBMS), "avg_tls_ms", formatEdgeNodeQualityMetric(summary.AvgTLSHandshakeMS), "avg_upstream_ms", formatEdgeNodeQualityMetric(summary.AvgUpstreamMS), "avg_total_ms", formatEdgeNodeQualityMetric(summary.AvgTotalMS), "avg_upload_bps", formatEdgeNodeQualityMetric(summary.AvgUploadBPS), "min_upload_bps", fmt.Sprintf("%d", summary.MinUploadBPS), "avg_body_read_ms", formatEdgeNodeQualityMetric(summary.AvgBodyReadMS), "avg_max_read_gap_ms", formatEdgeNodeQualityMetric(summary.AvgMaxReadGapMS), "body_incomplete", fmt.Sprintf("%d", summary.BodyIncompleteCount), "body_read_errors", fmt.Sprintf("%d", summary.BodyReadErrorCount), "avg_response_egress_bps", formatEdgeNodeQualityMetric(summary.AvgResponseEgressBPS), "avg_response_write_ms", formatEdgeNodeQualityMetric(summary.AvgResponseWriteMS), "avg_origin_dns_ms", formatEdgeNodeQualityMetric(summary.AvgOriginDNSMS), "avg_origin_connect_ms", formatEdgeNodeQualityMetric(summary.AvgOriginConnectMS), "avg_origin_write_ms", formatEdgeNodeQualityMetric(summary.AvgOriginWriteMS), "avg_origin_wait_ms", formatEdgeNodeQualityMetric(summary.AvgOriginWaitMS), "avg_origin_ttfb_ms", formatEdgeNodeQualityMetric(summary.AvgOriginTTFBMS), "avg_origin_total_ms", formatEdgeNodeQualityMetric(summary.AvgOriginTotalMS), "avg_active_requests", formatEdgeNodeQualityMetric(summary.AvgActiveRequests), "avg_active_body_buffers", formatEdgeNodeQualityMetric(summary.AvgActiveBodyBuffers), "avg_client_tcp_rtt_ms", formatEdgeNodeQualityMetric(summary.AvgClientTCPRTTMS), "avg_client_tcp_rttvar_ms", formatEdgeNodeQualityMetric(summary.AvgClientTCPRTTVarMS), "client_tcp_retrans_rate", formatEdgeNodeQualityRate(summary.ClientTCPRetransRate), "client_tcp_rto_rate", formatEdgeNodeQualityRate(summary.ClientTCPRTORate), "cache_hit_rate", formatEdgeNodeQualityRate(summary.CacheHitRate), "tls_status", strings.TrimSpace(summary.TLSStatus), "cache_status", strings.TrimSpace(summary.CacheStatus), "caddy_routes", fmt.Sprintf("%d", summary.CaddyRouteCount), "route_bundle", strings.TrimSpace(summary.RouteBundleVersion), "dns_bundle", strings.TrimSpace(summary.DNSBundleVersion), "last_sampled", formatOptionalEdgeTime(summary.LastSampledAt), "generated_at", formatTime(response.GeneratedAt))
		if len(response.Routes) == 0 {
			return
		}
		out.Println()
		out.Do(writeEdgeNodeQualityRouteTable(out, response.Routes))
	})
}

func writeEdgeNodeQualityRouteTable(w io.Writer, routes []model.EdgeNodeQualityRoute) error {
	sorted := append([]model.EdgeNodeQualityRoute(nil), routes...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Hostname != sorted[j].Hostname {
			return sorted[i].Hostname < sorted[j].Hostname
		}
		if sorted[i].PathPrefix != sorted[j].PathPrefix {
			return sorted[i].PathPrefix < sorted[j].PathPrefix
		}
		if sorted[i].Method != sorted[j].Method {
			return sorted[i].Method < sorted[j].Method
		}
		return sorted[i].TrafficClass < sorted[j].TrafficClass
	})
	return writeTabTable(w,
		"HOSTNAME\tPATH\tMETHOD\tCLASS\tREQUESTS\tERROR_RATE\tAVG_TTFB_MS\tUPLOAD_BPS\tBODY_READ_MS\tORIGIN_TTFB_MS\tRESP_BPS\tCACHE_HIT\tLAST_SAMPLED", func(tw *errWriter) {
			for _, route := range sorted {
				path := strings.TrimSpace(route.PathPrefix)
				if path == "" {
					path = "/"
				}
				tw.Printf("%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
					strings.TrimSpace(route.Hostname),
					path,
					strings.TrimSpace(route.Method),
					strings.TrimSpace(route.TrafficClass),
					route.RequestCount,
					formatEdgeNodeQualityRate(route.ErrorRate),
					formatEdgeNodeQualityMetric(route.AvgTTFBMS),
					formatEdgeNodeQualityMetric(route.AvgUploadBPS),
					formatEdgeNodeQualityMetric(route.AvgBodyReadMS),
					formatEdgeNodeQualityMetric(route.AvgOriginTTFBMS),
					formatEdgeNodeQualityMetric(route.AvgResponseEgressBPS),
					formatEdgeNodeQualityRate(route.CacheHitRate),
					formatOptionalEdgeTime(route.LastSampledAt))
			}
		})
}

func formatEdgeNodeQualityRate(value float64) string {
	return fmt.Sprintf("%.2f%%", value*100)
}

func formatEdgeNodeQualityMetric(value float64) string {
	return fmt.Sprintf("%.1f", value)
}

func writeEdgeGroup(w io.Writer, group model.EdgeGroup) error {
	return writeKVs(w, "edge_group", strings.TrimSpace(group.ID), "status", strings.TrimSpace(group.Status), "region", strings.TrimSpace(group.Region), "country", strings.TrimSpace(group.Country), "nodes", fmt.Sprintf("%d", group.NodeCount), "healthy_nodes", fmt.Sprintf("%d", group.HealthyNodeCount), "has_healthy_nodes", fmt.Sprintf("%t", group.HasHealthyNodes), "last_seen", formatOptionalEdgeTime(group.LastSeenAt))
}

func writeEdgeNodeTable(w io.Writer, nodes []model.EdgeNode) error {
	sorted := append([]model.EdgeNode(nil), nodes...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].EdgeGroupID != sorted[j].EdgeGroupID {
			return sorted[i].EdgeGroupID < sorted[j].EdgeGroupID
		}
		return sorted[i].ID < sorted[j].ID
	})
	return writeTabTable(w,
		"EDGE_ID\tGROUP\tMODE\tCANARY\tWEIGHT\tPROBE\tDNS_ELIGIBLE\tGATE\tSTATUS\tHEALTHY\tDRAINING\tROUTE_BUNDLE\tTLS\tCADDY_ROUTES\tLAST_SEEN\tGLOBAL_DNS_INTENT\tGLOBAL_DNS_SERVING_EVIDENCE", func(tw *errWriter) {
			for _, node := range sorted {
				intent, evidence := edgeNodeDNSTableFields(node.Observation)
				tw.Printf("%s\t%s\t%s\t%s\t%d\t%s\t%t\t%s\t%s\t%t\t%t\t%s\t%s\t%d\t%s\t%s\t%s\n",
					strings.TrimSpace(node.ID),
					strings.TrimSpace(node.EdgeGroupID),
					cliEdgeNodeWorkloadMode(node),
					cliEdgeNodeCanaryState(node),
					cliEdgeNodeCanaryWeight(node),
					cliEdgeNodePublicProbeStatus(node),
					cliEdgeNodeDNSEligible(node),
					cliEdgeNodeDNSGateReason(node),
					strings.TrimSpace(node.Status),
					node.Healthy,
					node.Draining,
					strings.TrimSpace(node.RouteBundleVersion),
					strings.TrimSpace(node.TLSStatus),
					node.CaddyRouteCount,
					formatOptionalEdgeTime(node.LastSeenAt),
					intent,
					evidence)
			}
		})
}

func cliEdgeNodeWorkloadMode(node model.EdgeNode) string {
	mode := model.NormalizeEdgeWorkloadMode(node.WorkloadMode)
	if mode == "" {
		mode = model.EdgeWorkloadModeStatic
	}
	return mode
}

func cliEdgeNodeCanaryState(node model.EdgeNode) string {
	state := model.NormalizeEdgeCanaryState(node.CanaryState)
	if state != "" {
		return state
	}
	if cliEdgeNodeWorkloadMode(node) == model.EdgeWorkloadModeDynamic {
		return model.EdgeCanaryStateJoined
	}
	return model.EdgeCanaryStateActive
}

func cliEdgeNodeCanaryWeight(node model.EdgeNode) int {
	if node.CanaryWeight > 0 {
		return node.CanaryWeight
	}
	if cliEdgeNodeCanaryState(node) == model.EdgeCanaryStateActive {
		return 100
	}
	if cliEdgeNodeCanaryState(node) == model.EdgeCanaryStateCanary {
		return 1
	}
	return 0
}

func cliEdgeNodePublicProbeStatus(node model.EdgeNode) string {
	status := model.NormalizeEdgePublicProbeStatus(node.PublicProbeStatus)
	if status == "" {
		status = model.EdgePublicProbeStatusUnknown
	}
	return status
}

func cliEdgeNodeRouteReady(node model.EdgeNode) bool {
	return strings.TrimSpace(node.RouteBundleVersion) != "" ||
		strings.TrimSpace(node.ServingGeneration) != "" ||
		strings.TrimSpace(node.CaddyAppliedVersion) != ""
}

func cliEdgeNodeTLSReady(node model.EdgeNode) bool {
	status := strings.ToLower(strings.TrimSpace(node.TLSStatus))
	return status == "" || status == "ready" || status == "ok" || status == "healthy"
}

func cliEdgeNodeDNSEligible(node model.EdgeNode) bool {
	return cliEdgeNodeDNSGateReason(node) == "eligible"
}

func cliEdgeNodeDNSGateReason(node model.EdgeNode) string {
	if node.Draining {
		return "draining"
	}
	if !node.Healthy {
		return "not_healthy"
	}
	if !cliEdgeNodeRouteReady(node) {
		return "route_not_ready"
	}
	if !cliEdgeNodeTLSReady(node) {
		return "tls_not_ready"
	}
	if cliEdgeNodeWorkloadMode(node) != model.EdgeWorkloadModeDynamic {
		return "eligible"
	}
	switch cliEdgeNodeCanaryState(node) {
	case model.EdgeCanaryStateCanary, model.EdgeCanaryStateActive:
	default:
		return "not_canary"
	}
	if cliEdgeNodeCanaryWeight(node) <= 0 {
		return "zero_weight"
	}
	if cliEdgeNodePublicProbeStatus(node) == model.EdgePublicProbeStatusFailing {
		return "probe_failed"
	}
	return "eligible"
}

func writeEdgeGroupTable(w io.Writer, groups []model.EdgeGroup) error {
	sorted := append([]model.EdgeGroup(nil), groups...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ID < sorted[j].ID
	})
	return writeTabTable(w,
		"GROUP\tSTATUS\tNODES\tHEALTHY\tHAS_HEALTHY\tREGION\tCOUNTRY\tLAST_SEEN", func(tw *errWriter) {
			for _, group := range sorted {
				tw.Printf("%s\t%s\t%d\t%d\t%t\t%s\t%s\t%s\n",
					strings.TrimSpace(group.ID),
					strings.TrimSpace(group.Status),
					group.NodeCount,
					group.HealthyNodeCount,
					group.HasHealthyNodes,
					strings.TrimSpace(group.Region),
					strings.TrimSpace(group.Country),
					formatOptionalEdgeTime(group.LastSeenAt))
			}
		})
}

func formatOptionalEdgeTime(value *time.Time) string {
	if value == nil || value.IsZero() {
		return ""
	}
	return formatTime(*value)
}
