package platformconfig

import (
	"cmp"
	"slices"

	"fugue/internal/model"
	"fugue/internal/routebinding"
	"fugue/internal/routeproof"
)

type appVersionPath struct{ host, path string }

// PlanAppVersionReadiness derives requirements with the same projection and
// binding functions as Edge and the DNS compiler. The only policy change
// permitted here is one existing application's release partition. The result
// is a plan, not a signed artifact, lease, or observation.
func PlanAppVersionReadiness(base *DNSReadinessPlan, policy PolicySnapshot, cachePolicies any,
	desired TrafficPolicyConstraint, runtime, generation string, before, after []CompiledRoute) (*DNSReadinessPlan, error) {
	bad := ErrAppVersionChangeNotIsolated
	if err := ValidateAppVersionRouteEdit(desired.TenantID, desired.AppID, runtime, generation, before, after); err != nil {
		return nil, err
	}
	if err := ValidateDNSReadinessPlan(base, policy.DNSReadiness); err != nil {
		return nil, err
	}
	if policy.PublicationRole != "" || policy.Scope != GlobalScopeKey {
		return nil, bad
	}
	next := policy
	next.TrafficConstraints = slices.Clone(policy.TrafficConstraints)
	i := slices.IndexFunc(next.TrafficConstraints, func(r TrafficPolicyConstraint) bool { return r.AppID == desired.AppID })
	if i < 0 {
		return nil, bad
	}
	old := next.TrafficConstraints[i]
	sameBoundary := desired
	sameBoundary.Mode, sameBoundary.StableReleaseID, sameBoundary.CandidateReleaseID = old.Mode, old.StableReleaseID, old.CandidateReleaseID
	sameBoundary.StableWeight, sameBoundary.CandidateWeight = old.StableWeight, old.CandidateWeight
	if old != sameBoundary {
		return nil, bad
	}
	next.TrafficConstraints[i] = desired
	project := func(rows []CompiledRoute, p PolicySnapshot) (model.EdgeRouteIntentSnapshot, error) {
		content := map[string]any{"routes": rows, "policy": p}
		if cachePolicies != nil {
			content["cache_policies"] = cachePolicies
		}
		return ProjectRouteArtifact(model.PlatformArtifact{Content: content})
	}
	prior, err := project(before, policy)
	if err != nil {
		return nil, err
	}
	successor, err := project(after, next)
	if err != nil {
		return nil, err
	}
	if base == nil {
		return nil, nil
	}
	type pair struct{ prior, next model.EdgeRouteIntent }
	scope := make(map[appVersionPath]pair, len(prior.Routes))
	for i, r := range prior.Routes {
		n := successor.Routes[i]
		if n.Hostname != r.Hostname || n.PathPrefix != r.PathPrefix {
			return nil, bad
		}
		scope[appVersionPath{r.Hostname, r.PathPrefix}] = pair{r, n}
	}
	type target struct {
		appVersionPath
		group string
	}
	edits := make(map[target]AppVersionReadinessEdit)
	for _, p := range base.Probes {
		path := appVersionPath{p.Hostname, p.Path}
		r, ok := scope[path]
		if !ok {
			continue
		}
		k := target{path, p.EdgeGroupID}
		edit, exists := edits[k]
		if !exists {
			beforeDigest, err := routeproof.Digest(routebinding.FromIntent(r.prior, p.EdgeGroupID))
			if err != nil {
				return nil, err
			}
			afterDigest, err := routeproof.Digest(routebinding.FromIntent(r.next, p.EdgeGroupID))
			if err != nil {
				return nil, err
			}
			edit = AppVersionReadinessEdit{p.Hostname, p.Path, p.EdgeGroupID, beforeDigest, afterDigest}
			edits[k] = edit
		}
		if p.RouteDigest != edit.BeforeDigest || p.State != "" || p.StaticEdge != nil || p.PreviousAuthority != nil || p.CellPublicationDigest != "" {
			return nil, bad
		}
	}
	changes := make([]AppVersionReadinessEdit, 0, len(edits))
	for _, e := range edits {
		if e.BeforeDigest != e.AfterDigest {
			changes = append(changes, e)
		}
	}
	if len(changes) == 0 {
		return cloneAppVersionReadinessPlan(base), nil
	}
	return ComposeAppVersionReadiness(base, policy.DNSReadiness, changes)
}

// AppVersionReadinessDigest compares the application requirements and every
// record that refers to them, including owners whose name is an alias of the
// routed host. An unrelated record's readiness refresh is not a mismatch.
func AppVersionReadinessDigest(plan *DNSReadinessPlan, routes []CompiledRoute) (string, error) {
	view := DNSReadinessPlan{}
	if plan == nil {
		return Digest(view)
	}
	scope := make(map[appVersionPath]bool, len(routes))
	for _, r := range routes {
		scope[appVersionPath{r.Hostname, model.NormalizeAppRoutePathPrefix(r.PathPrefix)}] = true
	}
	ids := make(map[string]bool)
	for _, p := range plan.Probes {
		if scope[appVersionPath{p.Hostname, p.Path}] {
			view.Probes = append(view.Probes, p)
			ids[p.ID] = true
		}
	}
	slices.SortFunc(view.Probes, func(a, b DNSReadinessProbe) int { return cmp.Compare(a.ID, b.ID) })
	for _, r := range plan.Records {
		found := false
		for _, t := range r.Targets {
			if slices.ContainsFunc(t.ProbeIDs, func(id string) bool { return ids[id] }) {
				found = true
				break
			}
		}
		if found {
			r.Targets = slices.Clone(r.Targets)
			for i := range r.Targets {
				r.Targets[i].ProbeIDs = slices.Clone(r.Targets[i].ProbeIDs)
				slices.Sort(r.Targets[i].ProbeIDs)
			}
			view.Records = append(view.Records, r)
		}
	}
	slices.SortFunc(view.Records, func(a, b DNSReadinessRecord) int { return cmp.Compare(a.Hostname, b.Hostname) })
	return Digest(view)
}
