package platformconfig

import (
	"cmp"
	"slices"
)

// AppVersionDNSDelta is a requirement-only program. A receiver replays it
// against the DNS plan it already authenticated, rather than trusting a
// replacement record or a producer's readiness result. The digests cover
// every record referencing an edited path, with all its targets and sibling
// probes. Neither digest is a publication selection or a serving receipt.
type AppVersionDNSDelta struct {
	Edits        []AppVersionReadinessEdit `json:"edits"`
	BeforeDigest string                    `json:"before_digest"`
	AfterDigest  string                    `json:"after_digest"`
}

type appVersionDNSVerification struct {
	Plan   *DNSReadinessPlan
	Before DNSReadinessPlan
	After  DNSReadinessPlan
}

// planAppVersionDNSDelta constructs the successor by exact substitution, not
// from caller-supplied records. The empty edit is represented by no delta.
func planAppVersionDNSDelta(base *DNSReadinessPlan, policy *DNSReadinessPolicy, edits []AppVersionReadinessEdit) (*DNSReadinessPlan, *AppVersionDNSDelta, error) {
	if len(edits) == 0 {
		return cloneAppVersionReadinessPlan(base), nil, nil
	}
	edits = slices.Clone(edits)
	slices.SortFunc(edits, compareAppVersionReadinessEdits)
	result, err := replayAppVersionDNSDelta(base, policy, edits)
	if err != nil {
		return nil, nil, err
	}
	before, err := Digest(result.Before)
	if err != nil {
		return nil, nil, err
	}
	after, err := Digest(result.After)
	if err != nil {
		return nil, nil, err
	}
	return result.Plan, &AppVersionDNSDelta{Edits: edits, BeforeDigest: before, AfterDigest: after}, nil
}

// ApplyAppVersionDNSDelta returns the full requirement plan and a separate,
// complete scoped plan to probe afresh. In particular, the scoped plan also
// includes unchanged sibling probes; a consumer cannot reuse a partial old
// quorum when it advances an alias or either address family.
func ApplyAppVersionDNSDelta(base *DNSReadinessPlan, policy *DNSReadinessPolicy, delta AppVersionDNSDelta) (next, toObserve *DNSReadinessPlan, err error) {
	result, err := replayAppVersionDNSDelta(base, policy, delta.Edits)
	if err != nil {
		return nil, nil, err
	}
	before, err := Digest(result.Before)
	if err != nil || before != delta.BeforeDigest {
		return nil, nil, ErrAppVersionChangeNotIsolated
	}
	after, err := Digest(result.After)
	if err != nil || after != delta.AfterDigest || before == after {
		return nil, nil, ErrAppVersionChangeNotIsolated
	}
	return result.Plan, &result.After, nil
}

func compareAppVersionReadinessEdits(a, b AppVersionReadinessEdit) int {
	return cmp.Or(cmp.Compare(a.Hostname, b.Hostname), cmp.Compare(a.Path, b.Path), cmp.Compare(a.EdgeGroupID, b.EdgeGroupID))
}

func replayAppVersionDNSDelta(base *DNSReadinessPlan, policy *DNSReadinessPolicy, edits []AppVersionReadinessEdit) (appVersionDNSVerification, error) {
	if !slices.IsSortedFunc(edits, compareAppVersionReadinessEdits) {
		return appVersionDNSVerification{}, ErrAppVersionChangeNotIsolated
	}
	next, err := ComposeAppVersionReadiness(base, policy, edits)
	if err != nil {
		return appVersionDNSVerification{}, err
	}
	paths := make(map[appVersionPath]bool, len(edits))
	for _, e := range edits {
		paths[appVersionPath{e.Hostname, e.Path}] = true
	}
	versionProbeIDs := func(plan *DNSReadinessPlan) map[string]bool {
		ids := make(map[string]bool)
		for _, p := range plan.Probes {
			if paths[appVersionPath{p.Hostname, p.Path}] {
				ids[p.ID] = true
			}
		}
		return ids
	}
	closure := func(plan *DNSReadinessPlan) (DNSReadinessPlan, error) {
		ids := versionProbeIDs(plan)
		all := make(map[string]bool, len(ids))
		var view DNSReadinessPlan
		for _, r := range plan.Records {
			if !slices.ContainsFunc(r.Targets, func(t DNSReadinessTarget) bool {
				return slices.ContainsFunc(t.ProbeIDs, func(id string) bool { return ids[id] })
			}) {
				continue
			}
			view.Records = append(view.Records, r)
			for _, target := range r.Targets {
				for _, id := range target.ProbeIDs {
					all[id] = true
				}
			}
		}
		for _, p := range plan.Probes {
			if all[p.ID] {
				// A version-only program must not assume the power to replace
				// independent static or Cell authorities used in this quorum.
				if p.StaticEdge != nil || p.PreviousAuthority != nil || p.CellPublicationDigest != "" {
					return DNSReadinessPlan{}, ErrAppVersionChangeNotIsolated
				}
				view.Probes = append(view.Probes, p)
			}
		}
		if len(view.Records) == 0 {
			return DNSReadinessPlan{}, ErrAppVersionChangeNotIsolated
		}
		view = *cloneAppVersionReadinessPlan(&view)
		slices.SortFunc(view.Probes, func(a, b DNSReadinessProbe) int { return cmp.Compare(a.ID, b.ID) })
		slices.SortFunc(view.Records, func(a, b DNSReadinessRecord) int { return cmp.Compare(a.Hostname, b.Hostname) })
		for i := range view.Records {
			for j := range view.Records[i].Targets {
				slices.Sort(view.Records[i].Targets[j].ProbeIDs)
			}
		}
		return view, ValidateDNSReadinessPlan(&view, policy)
	}
	before, err := closure(base)
	if err != nil {
		return appVersionDNSVerification{}, err
	}
	after, err := closure(next)
	if err != nil {
		return appVersionDNSVerification{}, err
	}
	return appVersionDNSVerification{Plan: next, Before: before, After: after}, nil
}
