package platformconfig

import (
	"encoding/json"
	"reflect"
	"slices"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
)

// AppVersionProofPlan is a deterministic change to requirements. It contains
// no observations and cannot select a consumer assignment or renew a lease.
type AppVersionProofPlan struct {
	DNS      *DNSReadinessPlan
	DNSDelta *AppVersionDNSDelta
	Edge     []edgetopology.RouteGrant
	// Route contains the complete successor route rows in predecessor order;
	// Policy preserves all authority except the requested release partition.
	Route  []CompiledRoute
	Policy PolicySnapshot
}

// PlanAppVersionProofs derives both ingress proofs from the same prior Route
// and DNS compilation and the same version-only edit. Callers authenticate
// the selected parent, every member, and the target workload independently.
func PlanAppVersionProofs(intent PlatformIntent, route model.PlatformArtifact, dns DNSArtifactPayload,
	desired TrafficPolicyConstraint, runtime, generation string, before, after []CompiledRoute) (AppVersionProofPlan, error) {
	var out AppVersionProofPlan
	if route.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle || LineageFromArtifact(route) != dns.Lineage ||
		dns.Lineage.IntentDigest == "" || dns.Lineage.PolicyDigest == "" || dns.Lineage.InputSnapshotDigest == "" ||
		dns.PreviousTrafficPublication != nil || len(dns.CellRoutePublications) != 0 || dns.CellDNSSource != nil {
		return out, ErrAppVersionChangeNotIsolated
	}
	intentDigest, err := Digest(intent)
	if err != nil || intentDigest != dns.Lineage.IntentDigest || intent.Generation != dns.Lineage.IntentGeneration {
		return out, ErrAppVersionChangeNotIsolated
	}
	// A caller cannot omit an app path or substitute an otherwise valid route
	// from another publication. This also covers hosts without Edge grants.
	var prior struct {
		Routes []CompiledRoute `json:"routes"`
		Policy PolicySnapshot  `json:"policy"`
	}
	raw, err := json.Marshal(route.Content)
	if err != nil || json.Unmarshal(raw, &prior) != nil || len(prior.Routes) > 10000 {
		return out, ErrAppVersionChangeNotIsolated
	}
	digest, err := Digest(prior.Policy)
	if err != nil || digest != dns.Lineage.PolicyDigest || prior.Policy.Generation != dns.Lineage.PolicyGeneration ||
		!reflect.DeepEqual(prior.Policy, dns.Policy) {
		return out, ErrAppVersionChangeNotIsolated
	}
	rows := slices.DeleteFunc(slices.Clone(prior.Routes), func(r CompiledRoute) bool { return r.AppID != desired.AppID || r.TenantID != desired.TenantID })
	if !reflect.DeepEqual(rows, before) || reflect.DeepEqual(before, after) {
		return out, ErrAppVersionChangeNotIsolated
	}
	nextPolicy, err := appVersionSuccessorPolicy(prior.Policy, desired)
	if err != nil || validatePolicyRules(nextPolicy) != nil {
		return out, ErrAppVersionChangeNotIsolated
	}
	// Even a route with well-formed release IDs, ports and weights is not
	// the desired partition unless every path executes precisely that policy.
	// Do not accept the compiler's stable fallback as a successful fast edit.
	for _, r := range after {
		if !appVersionRouteMatchesTrafficPolicy(r, desired) {
			return out, ErrAppVersionChangeNotIsolated
		}
	}
	edits, err := planAppVersionReadinessEdits(dns.ReadinessPlan, dns.Policy, route.Content["cache_policies"], desired, runtime, generation, before, after)
	if err != nil {
		return out, err
	}
	readiness, delta, err := planAppVersionDNSDelta(dns.ReadinessPlan, dns.Policy.DNSReadiness, edits)
	if err != nil {
		return out, err
	}
	if err := ValidateDNSQueryViews(dns.QueryViews, dns.Records, dns.ConsumerViews, readiness, dns.Policy); err != nil {
		return out, err
	}
	grants, err := PlanAppVersionEdgeSelection(intent, route, dns.Policy, desired, runtime, generation, before, after)
	if err != nil {
		return out, err
	}
	replacement := make(map[appVersionPath]CompiledRoute, len(after))
	key := func(r CompiledRoute) appVersionPath {
		return appVersionPath{r.Hostname, model.NormalizeAppRoutePathPrefix(r.PathPrefix)}
	}
	for _, r := range after {
		replacement[key(r)] = r
	}
	for i, r := range prior.Routes {
		if r.AppID == desired.AppID && r.TenantID == desired.TenantID {
			prior.Routes[i] = replacement[key(r)]
		}
	}
	return AppVersionProofPlan{DNS: readiness, DNSDelta: delta, Edge: grants, Route: prior.Routes, Policy: nextPolicy}, nil
}

func appVersionRouteMatchesTrafficPolicy(route CompiledRoute, policy TrafficPolicyConstraint) bool {
	stable, candidate := policy.StableWeight, policy.CandidateWeight
	switch policy.Mode {
	case model.AppTrafficModeSingle, model.AppTrafficModePaused:
		stable, candidate = 100, 0
	case model.AppTrafficModeCanary, model.AppTrafficModeWeighted:
	default:
		return false
	}
	pos := 0
	for _, target := range []struct {
		id, role string
		weight   int
	}{
		{policy.StableReleaseID, model.AppReleaseRoleStable, stable},
		{policy.CandidateReleaseID, model.AppReleaseRoleCandidate, candidate},
	} {
		if target.weight == 0 {
			continue
		}
		if pos >= len(route.Upstreams) {
			return false
		}
		u := route.Upstreams[pos]
		if u.ReleaseID != target.id || u.Role != target.role || u.Weight != target.weight {
			return false
		}
		pos++
	}
	return pos == len(route.Upstreams)
}
