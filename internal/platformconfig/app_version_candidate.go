package platformconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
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
	return compileAppVersionCandidate(before, priorRoute, priorDNS, priorTLS, desired, runtime, generation, oldRoutes, newRoutes, observed, at, nil, nil)
}

// CompileAppVersionCandidateWithCustody uses the normal hosted publisher's
// independently verified predecessor. It can re-pin existing reservations
// to that predecessor but cannot create, remove, or change any reservation.
func CompileAppVersionCandidateWithCustody(before CompileRequest, priorRoute, priorDNS, priorTLS model.PlatformArtifact,
	desired TrafficPolicyConstraint, runtime, generation string, oldRoutes, newRoutes []CompiledRoute,
	observed []ReleaseObservation, at time.Time, source HostedAddressSource) (CompileResult, error) {
	return compileAppVersionCandidate(before, priorRoute, priorDNS, priorTLS, desired, runtime, generation, oldRoutes, newRoutes, observed, at, &source, nil)
}

// CompileProducedAppVersionCandidate also pins the selected producer's
// provenance in the successor's input; none of these are predecessor facts.
func CompileProducedAppVersionCandidate(before CompileRequest, priorRoute, priorDNS, priorTLS model.PlatformArtifact,
	desired TrafficPolicyConstraint, runtime, generation string, oldRoutes, newRoutes []CompiledRoute,
	observed []ReleaseObservation, at time.Time, custody *HostedAddressSource, facts map[string]any) (CompileResult, error) {
	return compileAppVersionCandidate(before, priorRoute, priorDNS, priorTLS, desired, runtime, generation, oldRoutes, newRoutes, observed, at, custody, facts)
}

func compileAppVersionCandidate(before CompileRequest, priorRoute, priorDNS, priorTLS model.PlatformArtifact,
	desired TrafficPolicyConstraint, runtime, generation string, oldRoutes, newRoutes []CompiledRoute,
	observed []ReleaseObservation, at time.Time, custody *HostedAddressSource, facts map[string]any) (CompileResult, error) {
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
	// Do not pick up the separate retained-traffic or authority-transition lanes.
	if len(r.RetainedTrafficPartitions) != 0 || before.PreviousTrafficPublication != nil ||
		len(before.CellRoutePublications) != 0 || r.CapturedAt == nil || at.Before(*r.CapturedAt) ||
		!AppVersionEvidenceDeadline(r, dns.Policy, desired, time.Time{}).After(at) {
		return reject("ineligible or expired predecessor input")
	}
	runtimeDigest, err := RuntimeSnapshotDigest(r)
	compactDigest, compactErr := RuntimeSnapshotDigest(ConfigurationRuntimeInput(r))
	// When v38 stores physical quality separately, both parts must be
	// authenticated independently; joining them does not re-create the
	// omitted arbitrary Facts from the original input.
	if err != nil || compactErr != nil || (runtimeDigest != dns.Lineage.InputSnapshotDigest &&
		(dns.Lineage.CompilerVersion != CompactOnlyInputCompilerVersion || r.Facts != nil ||
			dns.Lineage.RuntimeInputDigest == "" || compactDigest != dns.Lineage.RuntimeInputDigest)) {
		return reject("predecessor runtime input digest")
	}
	if quality := priorDNS.Metadata[QualityEvidenceDigestMetadata]; quality != "" {
		qualityDigest, err := RuntimeSnapshotDigest(QualityEvidenceInput(r))
		if err != nil || qualityDigest != quality {
			return reject("predecessor quality evidence unavailable")
		}
	}
	priorCustody, custodyDigest, custodyErr := HostedAddressAuthority(priorDNS)
	if custodyErr != nil || (priorCustody == nil) != (len(r.HostedAddressReservations) == 0) ||
		(priorCustody == nil) != (custody == nil) {
		return reject("hosted address custody missing or unexpected")
	}
	if custody != nil {
		digest, err := Digest(r.HostedAddressReservations)
		ref := custody.Publication
		if err != nil || digest != custodyDigest || ref.Validate() != nil || !custody.Authority.ExpiresAt.After(at) ||
			ref.RouteArtifactID != priorRoute.ID || ref.RouteArtifactDigest != priorRoute.ContentHash ||
			ref.DNSArtifactID != priorDNS.ID || ref.DNSArtifactDigest != priorDNS.ContentHash ||
			ref.TLSArtifactID != priorTLS.ID || ref.TLSArtifactDigest != priorTLS.ContentHash ||
			!reflect.DeepEqual(custody.Prior, dns) || !reflect.DeepEqual(custody.PriorIntent, before.Intent) ||
			!reflect.DeepEqual(custody.Inherited, r.HostedAddressReservations) ||
			!slices.Equal(custody.PriorHolds, custody.EffectiveHolds) ||
			slices.ContainsFunc(r.HostedAddressReservations, func(x HostedAddressReservation) bool { return x.Source != *priorCustody }) {
			return reject("hosted address custody binding or holds changed")
		}
		// Re-pin through the dedicated custody compiler. Do not present the
		// old reservations as the output of the new invocation.
		r.HostedAddressReservations = nil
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
	if facts != nil {
		r.Facts = facts
	}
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
			o.DeploymentGeneration != u.DeploymentGeneration || o.ObservedAt.Before(*before.RuntimeSnapshot.CapturedAt) ||
			o.ObservedAt.After(at) || at.Sub(o.ObservedAt) > time.Minute {
			return reject("target evidence identity or time")
		}
		delete(targets, o.ID)
		r.Releases = append(r.Releases, o)
	}
	req := CompileRequest{Intent: intent, Policy: policy, RuntimeSnapshot: r, CreatedAt: at, OmitOriginalInput: before.OmitOriginalInput}
	var out CompileResult
	if custody != nil {
		out, err = compileWithInheritedCustody(req, *custody)
		if err == nil && !sameHostedFleetCustody(custody.Inherited, out.InputSnapshot.HostedAddressReservations, custody.Publication) {
			return reject("hosted address custody drift")
		}
	} else {
		out, err = Compile(req)
	}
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

// AppVersionEvidenceDeadline returns an absolute upper bound for the retained
// compiler input, not a lease issued at successor capture or consumer apply.
// A publisher also supplies its positive LKG expiry and enforces the bound
// after recapture, at publication, and throughout the successor's lifetime.
func AppVersionEvidenceDeadline(in RuntimeSnapshot, policy PolicySnapshot, app TrafficPolicyConstraint, verifiedUntil time.Time) time.Time {
	if in.CapturedAt == nil || in.CapturedAt.IsZero() || policy.MaxStaleSeconds <= 0 || policy.MaxStaleSeconds > 86400 {
		return time.Time{}
	}
	age := time.Duration(policy.MaxStaleSeconds) * time.Second
	until := in.CapturedAt.Add(age)
	if !verifiedUntil.IsZero() && verifiedUntil.Before(until) {
		until = verifiedUntil
	}
	observe := func(at time.Time) {
		if at.IsZero() || at.After(*in.CapturedAt) {
			until = time.Time{}
		} else if expires := at.Add(age); expires.Before(until) {
			until = expires
		}
	}
	for _, f := range in.Origins {
		observe(f.ObservedAt)
	}
	for _, f := range in.Releases {
		if f.AppID != app.AppID || f.TenantID != app.TenantID {
			observe(f.ObservedAt)
		}
	}
	for _, f := range in.DNSEdgeEndpoints {
		observe(f.ObservedAt)
	}
	for _, f := range in.DNSConsumers {
		observe(f.ObservedAt)
	}
	for _, f := range in.DNSSelections {
		observe(f.ObservedAt)
	}
	for _, f := range in.DNSFlatten {
		observe(f.CheckedAt)
		observe(f.ObservedAt)
	}
	for _, f := range in.DNSPlacements {
		observe(f.CheckedAt)
		for _, c := range f.Candidates {
			observe(c.ObservedAt)
			// A signed placement can impose a much shorter lease than
			// MaxStaleSeconds. Recompiling it grants no additional time.
			if c.ValidUntil.Before(until) {
				until = c.ValidUntil
			}
		}
	}
	return until
}

// RestoreAppVersionQualityInput joins v38's split compiler inputs without
// changing the operational snapshot. Only the two signed receipt fields may
// come from quality history; a receipt cannot substitute a new selection.
func RestoreAppVersionQualityInput(in RuntimeSnapshot, receipts []DNSSelectionObservation, artifact model.PlatformArtifact) (RuntimeSnapshot, error) {
	if artifact.Metadata["compiler_version"] != CompactOnlyInputCompilerVersion || in.Facts != nil {
		return RuntimeSnapshot{}, ErrAppVersionChangeNotIsolated
	}
	digest, err := RuntimeSnapshotDigest(in)
	if err != nil || digest != artifact.Metadata["runtime_input_digest"] || len(receipts) > len(in.DNSSelections) {
		return RuntimeSnapshot{}, ErrAppVersionChangeNotIsolated
	}
	out := in
	out.DNSSelections = slices.Clone(in.DNSSelections)
	type key struct{ node, host, family string }
	positions := make(map[key]int, len(in.DNSSelections))
	for i, f := range in.DNSSelections {
		k := key{f.NodeID, f.Hostname, f.Type}
		if _, exists := positions[k]; exists {
			return RuntimeSnapshot{}, ErrAppVersionChangeNotIsolated
		}
		positions[k] = i
	}
	for _, f := range receipts {
		k := key{f.NodeID, f.Hostname, f.Type}
		i, present := positions[k]
		if !present || len(f.PhysicalEvidence) == 0 && len(f.RetainedPhysicalEvidence) == 0 {
			return RuntimeSnapshot{}, ErrAppVersionChangeNotIsolated
		}
		receipt, retained := f.PhysicalEvidence, f.RetainedPhysicalEvidence
		f.PhysicalEvidence, f.RetainedPhysicalEvidence = nil, nil
		if !reflect.DeepEqual(f, in.DNSSelections[i]) {
			return RuntimeSnapshot{}, ErrAppVersionChangeNotIsolated
		}
		out.DNSSelections[i].PhysicalEvidence = slices.Clone(receipt)
		out.DNSSelections[i].RetainedPhysicalEvidence = slices.Clone(retained)
		delete(positions, k)
	}
	digest, err = RuntimeSnapshotDigest(QualityEvidenceInput(out))
	if err != nil || digest != artifact.Metadata[QualityEvidenceDigestMetadata] {
		return RuntimeSnapshot{}, ErrAppVersionChangeNotIsolated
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
