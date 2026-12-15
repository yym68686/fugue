package platformconfig

import (
	"reflect"
	"slices"

	"fugue/internal/model"
)

// DNSRouteHold returns a single reader to keep on its own verified full
// publication. Only ordinary deployment and service handoffs qualify. Never
// hold a withdrawal, ownership change, route policy change or reallocation.
// This decides order only. Actual DNS convergence still requires live proofs.
func DNSRouteHold(group string, old, next DNSArtifactPayload) string {
	if old.ReadinessPlan == nil || next.ReadinessPlan == nil ||
		old.Policy.PublicationRole != "" || next.Policy.PublicationRole != "" || old.CellDNSSource != nil || next.CellDNSSource != nil {
		return ""
	}
	// Pool changes have their own transition semantics. In particular a
	// removed address must never be kept serving by the deployment path.
	if !reflect.DeepEqual(old.Policy.DNSQueryPolicy, next.Policy.DNSQueryPolicy) || len(old.ReadinessPlan.Records) != len(next.ReadinessPlan.Records) {
		return ""
	}
	previous := make(map[string]DNSReadinessRecord, len(old.ReadinessPlan.Records))
	for _, r := range old.ReadinessPlan.Records {
		previous[r.Hostname] = r
	}
	changed := map[string]DNSReadinessRecord{}
	for _, r := range next.ReadinessPlan.Records {
		prior, ok := previous[r.Hostname]
		if !ok || len(prior.Targets) != len(r.Targets) {
			return ""
		}
		for i, target := range r.Targets {
			oldTarget := prior.Targets[i]
			oldTarget.ProbeIDs = target.ProbeIDs
			if !reflect.DeepEqual(oldTarget, target) {
				return ""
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
						return ""
					}
					id = edge
					break
				}
				if id != "" {
					break
				}
			}
			if id == "" {
				return ""
			}
			if held != "" && held != id {
				return ""
			}
			if !DNSReadinessQuorum(previous[row.Name], func(t DNSReadinessTarget) bool { return t.EdgeID == id }) {
				return ""
			}
			held = id
		}
	}
	if held == "" {
		return ""
	}
	// The immutable expected set includes every worker. Waiting on all of it
	// before letting the held worker advance would deadlock. Check that even
	// unrelated DNS records can converge without that reader.
	for _, r := range next.ReadinessPlan.Records {
		if !DNSReadinessQuorum(r, func(t DNSReadinessTarget) bool { return t.EdgeID != held }) {
			return ""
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
				return ""
			}
		}
	}
	return held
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

// DeploymentOnlyRouteChange restricts staged delivery to active, stable
// application replacements with unchanged ownership and traffic policy.
func DeploymentOnlyRouteChange(before, after model.EdgeRouteIntentSnapshot) bool {
	if len(before.Routes) != len(after.Routes) || !reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies) {
		return false
	}
	changed := false
	for i, a := range before.Routes {
		b := after.Routes[i]
		a.Generation, a.DeploymentGeneration, a.CacheNamespace = b.Generation, b.DeploymentGeneration, b.CacheNamespace
		if !reflect.DeepEqual(a.Upstreams, b.Upstreams) {
			if a.TenantID == "" || a.AppID == "" || !model.EdgeRoutePolicyAllowsTraffic(a.RoutePolicy) || a.OriginStatus != model.EdgeRouteStatusActive || len(a.Upstreams) != 1 || len(b.Upstreams) != 1 {
				return false
			}
			old, next := a.Upstreams[0], b.Upstreams[0]
			if old.Status != model.EdgeRouteStatusActive || old.Role != model.AppReleaseRoleStable || old.ReleaseID == "" || next.ReleaseID == "" || old.UpstreamURL == "" || next.UpstreamURL == "" {
				return false
			}
			old.ReleaseID, old.DeploymentGeneration, old.UpstreamURL = next.ReleaseID, next.DeploymentGeneration, next.UpstreamURL
			if !reflect.DeepEqual(old, next) {
				return false
			}
			a.Upstreams = b.Upstreams
			changed = true
		}
		if !reflect.DeepEqual(a, b) {
			return false
		}
	}
	return changed
}
