package platformconfig

import (
	"cmp"
	"maps"
	"slices"

	"fugue/internal/model"
)

// AppVersionReadinessEdit substitutes the exact rendered proof for an existing
// host/path and physical Edge group. Its digests must be derived from the
// independently authenticated predecessor and validated application edit.
type AppVersionReadinessEdit struct {
	Hostname     string `json:"hostname"`
	Path         string `json:"path"`
	EdgeGroupID  string `json:"edge_group_id"`
	BeforeDigest string `json:"before_digest"`
	AfterDigest  string `json:"after_digest"`
}

// ComposeAppVersionReadiness changes requirements, not DNS records, topology,
// quorum, readiness observations or any serving lease. All references to the
// predecessor, including aliases and the second address family, must follow
// the replacement. Unknown or separately authorized probe forms fail closed.
func ComposeAppVersionReadiness(base *DNSReadinessPlan, policy *DNSReadinessPolicy, edits []AppVersionReadinessEdit) (*DNSReadinessPlan, error) {
	bad := ErrAppVersionChangeNotIsolated
	if base == nil || policy == nil || len(edits) == 0 || len(edits) > policy.MaxProbes || ValidateDNSReadinessPlan(base, policy) != nil {
		return nil, bad
	}
	type pathKey struct{ host, path string }
	type targetKey struct{ host, path, group string }
	scope := make(map[pathKey]bool, len(edits))
	changes := make(map[targetKey]AppVersionReadinessEdit, len(edits))
	for _, e := range edits {
		k := targetKey{e.Hostname, e.Path, e.EdgeGroupID}
		if !validDNSConsumerZone(e.Hostname) || e.Path != model.NormalizeAppRoutePathPrefix(e.Path) ||
			!platformRouteArtifactGroupID.MatchString(e.EdgeGroupID) || !trafficConsumerDigest.MatchString(e.BeforeDigest) ||
			!trafficConsumerDigest.MatchString(e.AfterDigest) || e.BeforeDigest == e.AfterDigest || changes[k].Hostname != "" {
			return nil, bad
		}
		scope[pathKey{e.Hostname, e.Path}] = true
		changes[k] = e
	}
	view := cloneAppVersionReadinessPlan(base)
	seen := make(map[targetKey]bool, len(changes))
	replacements := make(map[string]string)
	for i, p := range view.Probes {
		if !scope[pathKey{p.Hostname, p.Path}] {
			continue
		}
		k := targetKey{p.Hostname, p.Path, p.EdgeGroupID}
		e, ok := changes[k]
		if !ok || p.RouteDigest != e.BeforeDigest || p.State != "" || p.StaticEdge != nil ||
			p.PreviousAuthority != nil || p.CellPublicationDigest != "" {
			return nil, bad
		}
		oldID := p.ID
		p.RouteDigest = e.AfterDigest
		var err error
		p.ID, err = DNSReadinessProbeID(p)
		if err != nil {
			return nil, err
		}
		seen[k], replacements[oldID], view.Probes[i] = true, p.ID, p
	}
	if len(seen) != len(changes) {
		return nil, bad
	}
	slices.SortFunc(view.Probes, func(a, b DNSReadinessProbe) int { return cmp.Compare(a.ID, b.ID) })
	for i := range view.Records {
		for j := range view.Records[i].Targets {
			ids := view.Records[i].Targets[j].ProbeIDs
			changed := false
			for k, id := range ids {
				if replacement, ok := replacements[id]; ok {
					ids[k] = replacement
					changed = true
				}
			}
			if changed {
				slices.Sort(ids)
			}
		}
	}
	if ValidateDNSReadinessPlan(view, policy) != nil {
		return nil, bad
	}
	return view, nil
}

func cloneAppVersionReadinessPlan(base *DNSReadinessPlan) *DNSReadinessPlan {
	if base == nil {
		return nil
	}
	out := &DNSReadinessPlan{Probes: slices.Clone(base.Probes), Records: slices.Clone(base.Records)}
	for i := range out.Probes {
		p := &out.Probes[i]
		if p.StaticEdge != nil {
			v := *p.StaticEdge
			p.StaticEdge = &v
		}
		if p.PreviousAuthority != nil {
			v := *p.PreviousAuthority
			p.PreviousAuthority = &v
		}
	}
	for i := range out.Records {
		r := &out.Records[i]
		r.MinDistinctDomains = maps.Clone(r.MinDistinctDomains)
		r.Targets = slices.Clone(r.Targets)
		for j := range r.Targets {
			t := &r.Targets[j]
			t.FailureDomains = maps.Clone(t.FailureDomains)
			t.ProbeIDs = slices.Clone(t.ProbeIDs)
		}
	}
	return out
}
