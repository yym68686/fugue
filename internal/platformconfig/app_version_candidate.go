package platformconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"fugue/internal/model"
	"fugue/internal/trafficepoch"
)

// CompileAppVersionCandidate compiles a new ReleaseSet from an authenticated
// predecessor and one app's fresh workload observations. It neither captures
// global inputs nor authorizes selection. The caller must independently bind
// the predecessor, intent, runtime snapshot, desired revision and recipients.
// Admission must also preserve inherited evidence deadlines independently of
// the successor's capture time. The full compiler must produce exactly the
// program proved by the scoped edit: no other route, DNS answer, or embedded
// expiry may change.
func CompileAppVersionCandidate(before CompileRequest, priorRoute, priorDNS, priorTLS model.PlatformArtifact,
	desired TrafficPolicyConstraint, runtime, generation string, oldRoutes, newRoutes []CompiledRoute,
	observed []ReleaseObservation, at time.Time) (CompileResult, error) {
	var empty CompileResult
	reject := func(reason string) (CompileResult, error) {
		return empty, fmt.Errorf("application version candidate: %s: %w", reason, ErrAppVersionChangeNotIsolated)
	}
	dns, err := DecodeDNSArtifact(priorDNS)
	if err != nil || priorTLS.ArtifactKind != model.PlatformArtifactKindCaddyRouteConfig || LineageFromArtifact(priorTLS) != dns.Lineage {
		return reject("predecessor DNS or TLS lineage")
	}
	proof, err := PlanAppVersionProofs(before.Intent, priorRoute, dns, desired, runtime, generation, oldRoutes, newRoutes)
	if err != nil || proof.DNSDelta == nil {
		return reject("version-only proof")
	}
	r := before.RuntimeSnapshot
	// Hosted custody and retained traffic have separate authority and expiry
	// contracts. They must be rebased explicitly before this lane supports them.
	if len(r.HostedAddressReservations) != 0 || len(r.RetainedTrafficPartitions) != 0 || before.PreviousTrafficPublication != nil ||
		len(before.CellRoutePublications) != 0 || r.CapturedAt == nil || r.CapturedAt.IsZero() || at.Before(*r.CapturedAt) ||
		!at.Before(r.CapturedAt.Add(time.Duration(dns.Policy.MaxStaleSeconds)*time.Second)) {
		return reject("ineligible or expired predecessor input")
	}
	runtimeDigest, err := RuntimeSnapshotDigest(r)
	// Physical quality can be stored separately; a compact read is accepted only
	// when it exactly matches the predecessor's signed compiler input digest.
	if err != nil || (runtimeDigest != dns.Lineage.InputSnapshotDigest && runtimeDigest != dns.Lineage.RuntimeInputDigest) {
		return reject("predecessor runtime input digest")
	}
	if quality := priorDNS.Metadata[QualityEvidenceDigestMetadata]; quality != "" {
		qualityDigest, err := RuntimeSnapshotDigest(QualityEvidenceInput(r))
		if err != nil || qualityDigest != quality {
			return reject("predecessor quality evidence unavailable")
		}
	}
	intent := before.Intent
	intent.Routes = slices.Clone(intent.Routes)
	for i := range intent.Routes {
		route := &intent.Routes[i]
		if route.AppID != desired.AppID || route.TenantID != desired.TenantID {
			continue
		}
		route.DeploymentGeneration = generation
		route.CacheNamespace = trafficepoch.CompileRouteBinding(trafficepoch.RouteBindingInput{
			AppID: desired.AppID, DeploymentGeneration: generation, CachePolicyID: route.CachePolicyID,
		}).CacheNamespace
	}
	intent.Generation, err = PlatformIntentGeneration(intent)
	if err != nil {
		return empty, err
	}
	policy := proof.Policy
	policy.Generation, err = PolicySnapshotGeneration(policy)
	if err != nil {
		return empty, err
	}
	r.CapturedAt = &at
	r.IntentGeneration, r.PolicyGeneration = intent.Generation, policy.Generation
	r.Releases = slices.DeleteFunc(slices.Clone(r.Releases), func(o ReleaseObservation) bool {
		return o.TenantID == desired.TenantID && o.AppID == desired.AppID
	})
	if len(newRoutes) == 0 || len(observed) != len(newRoutes[0].Upstreams) {
		return reject("target evidence count")
	}
	targets := make(map[string]UpstreamIntent, len(observed))
	for _, u := range newRoutes[0].Upstreams {
		targets[u.ReleaseID] = u
	}
	for _, o := range observed {
		u, exists := targets[o.ID]
		if o.TenantID != desired.TenantID || o.AppID != desired.AppID || o.RuntimeID != runtime ||
			!exists || o.Status != model.EdgeRouteStatusActive || o.UpstreamURL != u.UpstreamURL ||
			o.DeploymentGeneration != u.DeploymentGeneration || o.ObservedAt.Before(*before.RuntimeSnapshot.CapturedAt) {
			return reject("target evidence identity or time")
		}
		delete(targets, o.ID)
		r.Releases = append(r.Releases, o)
	}
	out, err := Compile(CompileRequest{Intent: intent, Policy: policy, RuntimeSnapshot: r, CreatedAt: at, OmitOriginalInput: before.OmitOriginalInput})
	if err != nil {
		return empty, err
	}
	if !matchesAppVersionProgram(priorRoute, out.RouteArtifact, policy, map[string]any{"routes": proof.Route, "edge_selection_grants": proof.Edge}) ||
		!matchesAppVersionProgram(priorDNS, out.DNSArtifact, policy, map[string]any{"readiness_plan": proof.DNS}) ||
		!matchesAppVersionProgram(priorTLS, out.TLSArtifact, policy, nil) {
		return reject("compiler output drift")
	}
	return out, nil
}

func matchesAppVersionProgram(prior, next model.PlatformArtifact, policy PolicySnapshot, edits map[string]any) bool {
	if prior.ArtifactKind != next.ArtifactKind || prior.Scope.Key != next.Scope.Key {
		return false
	}
	want, got := maps.Clone(prior.Content), maps.Clone(next.Content)
	for _, m := range []map[string]any{want, got} {
		delete(m, "generation")
		delete(m, "lineage")
	}
	want["policy"] = policy
	// The compiler omits Edge grants when there is no selection constraint.
	// Never grant a new key when the predecessor format did not contain it.
	for k, v := range edits {
		if _, exists := want[k]; exists {
			want[k] = v
		}
	}
	canonicalDigest := func(content map[string]any) (string, error) {
		raw, err := json.Marshal(content)
		if err != nil {
			return "", err
		}
		var canonical map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&canonical); err != nil {
			return "", err
		}
		return Digest(canonical)
	}
	wantDigest, wantErr := canonicalDigest(want)
	gotDigest, gotErr := canonicalDigest(got)
	return wantErr == nil && gotErr == nil && wantDigest == gotDigest
}
