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
	DNS  *DNSReadinessPlan
	Edge []edgetopology.RouteGrant
}

// PlanAppVersionProofs derives both ingress proofs from the same prior Route
// and DNS compilation and the same version-only edit. Callers authenticate
// the selected parent, every member, and the target workload independently.
func PlanAppVersionProofs(intent PlatformIntent, route model.PlatformArtifact, dns DNSArtifactPayload,
	desired TrafficPolicyConstraint, runtime, generation string, before, after []CompiledRoute) (AppVersionProofPlan, error) {
	var out AppVersionProofPlan
	if route.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle || LineageFromArtifact(route) != dns.Lineage ||
		dns.Lineage.IntentDigest == "" || dns.Lineage.PolicyDigest == "" || dns.Lineage.InputSnapshotDigest == "" {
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
	if err != nil || digest != dns.Lineage.PolicyDigest || prior.Policy.Generation != dns.Lineage.PolicyGeneration {
		return out, ErrAppVersionChangeNotIsolated
	}
	rows := slices.DeleteFunc(prior.Routes, func(r CompiledRoute) bool { return r.AppID != desired.AppID || r.TenantID != desired.TenantID })
	if !reflect.DeepEqual(rows, before) {
		return out, ErrAppVersionChangeNotIsolated
	}
	readiness, err := PlanAppVersionReadiness(dns.ReadinessPlan, dns.Policy, route.Content["cache_policies"], desired, runtime, generation, before, after)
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
	return AppVersionProofPlan{DNS: readiness, Edge: grants}, nil
}
