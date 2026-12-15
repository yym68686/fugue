package platformconfig

import (
	"errors"
	"reflect"
	"slices"

	"fugue/internal/model"
)

// RouteTransition governs delivery order only. It grants no new serving
// authority and never renews an old publication. The reason is diagnostic.
// Only a deployment with a feasible, independent quorum may hold a reader.
type RouteTransition struct {
	Reason            DispatchReason
	HeldEdgeID        string
	PreviousReleaseID string
}

type DispatchReason string

const (
	OutsideStagedRollout         DispatchReason = "outside_staged_rollout"
	NoDistinctPredecessor        DispatchReason = "no_distinct_predecessor"
	BoundedPublication           DispatchReason = "bounded_publication"
	UnchangedRoutes              DispatchReason = "unchanged_routes"
	AuthorityOrPolicyChanged     DispatchReason = "authority_or_policy_changed"
	DeploymentReplacement        DispatchReason = "deployment_replacement"
	DNSPlanIneligible            DispatchReason = "dns_plan_ineligible"
	DNSPoolChanged               DispatchReason = "dns_pool_changed"
	NoCommonReader               DispatchReason = "no_common_reader"
	PredecessorQuorumUnavailable DispatchReason = "predecessor_quorum_unavailable"
	SuccessorQuorumUnavailable   DispatchReason = "successor_quorum_unavailable"
	DNSAdoptionPending           DispatchReason = "dns_adoption_pending"
	DNSAdoptionVerified          DispatchReason = "dns_adoption_verified"
)

// Directive is the existing v1 wire contract. Intermediate or unknown
// decisions must not degrade into an instruction to advance every reader.
func (t RouteTransition) Directive() (string, error) {
	switch t.Reason {
	case DNSAdoptionPending:
		if t.HeldEdgeID != "" && t.PreviousReleaseID != "" {
			return "wait " + t.HeldEdgeID + " " + t.PreviousReleaseID, nil
		}
	case OutsideStagedRollout, NoDistinctPredecessor, BoundedPublication, UnchangedRoutes,
		AuthorityOrPolicyChanged, DNSPlanIneligible, DNSPoolChanged, NoCommonReader,
		PredecessorQuorumUnavailable, SuccessorQuorumUnavailable, DNSAdoptionVerified:
		if t.HeldEdgeID == "" && t.PreviousReleaseID == "" {
			return "direct", nil
		}
	}
	return "", errors.New("incomplete route transition")
}

// WithDNS checks the already verified publications. Keep the cheap route
// comparison separate so renewals do not need DNS payloads or live probes.
func (t RouteTransition) WithDNS(group, prior string, old, next DNSArtifactPayload) RouteTransition {
	if t.Reason != DeploymentReplacement {
		return t
	}
	if old.ReadinessPlan == nil || next.ReadinessPlan == nil ||
		old.Policy.PublicationRole != "" || next.Policy.PublicationRole != "" || old.CellDNSSource != nil || next.CellDNSSource != nil {
		return RouteTransition{Reason: DNSPlanIneligible}
	}
	// Pool changes have their own transition semantics. In particular a
	// removed address must never be kept serving by the deployment path.
	if !reflect.DeepEqual(old.Policy.DNSQueryPolicy, next.Policy.DNSQueryPolicy) || len(old.ReadinessPlan.Records) != len(next.ReadinessPlan.Records) {
		return RouteTransition{Reason: DNSPoolChanged}
	}
	previous := make(map[string]DNSReadinessRecord, len(old.ReadinessPlan.Records))
	for _, r := range old.ReadinessPlan.Records {
		previous[r.Hostname] = r
	}
	changed := map[string]DNSReadinessRecord{}
	for _, r := range next.ReadinessPlan.Records {
		prior, ok := previous[r.Hostname]
		if !ok || len(prior.Targets) != len(r.Targets) {
			return RouteTransition{Reason: DNSPoolChanged}
		}
		for i, target := range r.Targets {
			oldTarget := prior.Targets[i]
			oldTarget.ProbeIDs = target.ProbeIDs
			if !reflect.DeepEqual(oldTarget, target) {
				return RouteTransition{Reason: DNSPoolChanged}
			}
		}
		if !reflect.DeepEqual(prior.Targets, r.Targets) {
			changed[r.Hostname] = r
		}
	}
	// Preserve the first common, authorized availability target. Require a
	// single consistent choice across all affected names and DNS readers.
	held := ""
	for _, v := range next.QueryViews {
		for _, row := range v.Records {
			policy := row.AnswerPolicy.Availability
			record, affected := changed[row.Name]
			if !affected || policy == nil || (row.Type != "A" && row.Type != "AAAA") {
				continue
			}
			id := ""
			for _, edge := range policy.OrderedEdgeIDs {
				for _, c := range row.Candidates {
					if c.EdgeID != edge || !dispatchCandidate(row.AnswerPolicy, c) || !dnsTargetAddress(c, row.Type, record) {
						continue
					}
					if c.EdgeGroupID != group {
						return RouteTransition{Reason: NoCommonReader}
					}
					id = edge
					break
				}
				if id != "" {
					break
				}
			}
			if id == "" {
				return RouteTransition{Reason: NoCommonReader}
			}
			if held != "" && held != id {
				return RouteTransition{Reason: NoCommonReader}
			}
			if !DNSReadinessQuorum(previous[row.Name], func(t DNSReadinessTarget) bool { return t.EdgeID == id }) {
				return RouteTransition{Reason: PredecessorQuorumUnavailable}
			}
			held = id
		}
	}
	if held == "" {
		return RouteTransition{Reason: NoCommonReader}
	}
	// The immutable expected set includes every worker. Waiting on all of it
	// before letting the held worker advance would deadlock. Check that even
	// unrelated DNS records can converge without that reader.
	for _, r := range next.ReadinessPlan.Records {
		if !DNSReadinessQuorum(r, func(t DNSReadinessTarget) bool { return t.EdgeID != held }) {
			return RouteTransition{Reason: SuccessorQuorumUnavailable}
		}
	}
	for _, view := range next.QueryViews {
		for _, row := range view.Records {
			if len(row.Candidates) == 0 {
				continue
			}
			if !slices.ContainsFunc(row.Candidates, func(c model.EdgeDNSAnswerCandidate) bool {
				return c.EdgeID != held && dispatchCandidate(row.AnswerPolicy, c)
			}) {
				return RouteTransition{Reason: SuccessorQuorumUnavailable}
			}
		}
	}
	return RouteTransition{Reason: DNSAdoptionPending, HeldEdgeID: held, PreviousReleaseID: prior}
}

// ObserveDNS only releases the hold on positive evidence from the exact
// required DNS set. Waiting for every Worker would include the held reader.
func (t RouteTransition) ObserveDNS(converged bool) RouteTransition {
	if t.Reason == DNSAdoptionPending && converged {
		return RouteTransition{Reason: DNSAdoptionVerified}
	}
	return t
}

// A signed availability fallback can serve outside the current quality
// ranking. This is only a feasibility check. DNS still runs the real selector,
// recovery window and wire probe before reporting convergence.
func dispatchCandidate(p model.DNSAnswerPolicy, c model.EdgeDNSAnswerCandidate) bool {
	if len(p.AllowedEdgeGroups) > 0 && !slices.Contains(p.AllowedEdgeGroups, c.EdgeGroupID) {
		return false
	}
	if a := p.Availability; a != nil {
		return slices.Contains(a.OrderedEdgeIDs, c.EdgeID)
	}
	if o := p.PhysicalOrder; o != nil {
		return slices.Contains(o.OrderedEdgeIDs, c.EdgeID)
	}
	if s := p.PhysicalSelection; s != nil {
		return slices.Contains(s.OrderedEdgeIDs, c.EdgeID)
	}
	return true
}

func dnsTargetAddress(c model.EdgeDNSAnswerCandidate, family string, record DNSReadinessRecord) bool {
	return slices.ContainsFunc(record.Targets, func(t DNSReadinessTarget) bool {
		return c.EdgeID == t.EdgeID && c.IP == t.Address && c.EdgeGroupID == t.EdgeGroupID && family == t.Family
	})
}

// EvaluateTransition restricts staged delivery to active, stable
// application replacements with unchanged ownership and traffic policy.
func EvaluateTransition(before, after model.EdgeRouteIntentSnapshot) RouteTransition {
	if len(before.Routes) != len(after.Routes) || !reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies) {
		return RouteTransition{Reason: AuthorityOrPolicyChanged}
	}
	changed := false
	for i, a := range before.Routes {
		b := after.Routes[i]
		a.Generation, a.DeploymentGeneration, a.CacheNamespace = b.Generation, b.DeploymentGeneration, b.CacheNamespace
		if !reflect.DeepEqual(a.Upstreams, b.Upstreams) {
			if a.TenantID == "" || a.AppID == "" || !model.EdgeRoutePolicyAllowsTraffic(a.RoutePolicy) || a.OriginStatus != model.EdgeRouteStatusActive || len(a.Upstreams) != 1 || len(b.Upstreams) != 1 {
				return RouteTransition{Reason: AuthorityOrPolicyChanged}
			}
			old, next := a.Upstreams[0], b.Upstreams[0]
			if old.Status != model.EdgeRouteStatusActive || old.Role != model.AppReleaseRoleStable || old.ReleaseID == "" || next.ReleaseID == "" || old.UpstreamURL == "" || next.UpstreamURL == "" {
				return RouteTransition{Reason: AuthorityOrPolicyChanged}
			}
			old.ReleaseID, old.DeploymentGeneration, old.UpstreamURL = next.ReleaseID, next.DeploymentGeneration, next.UpstreamURL
			if !reflect.DeepEqual(old, next) {
				return RouteTransition{Reason: AuthorityOrPolicyChanged}
			}
			a.Upstreams = b.Upstreams
			changed = true
		}
		if !reflect.DeepEqual(a, b) {
			return RouteTransition{Reason: AuthorityOrPolicyChanged}
		}
	}
	if changed {
		return RouteTransition{Reason: DeploymentReplacement}
	}
	return RouteTransition{Reason: UnchangedRoutes}
}
