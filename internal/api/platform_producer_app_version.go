package api

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/routeartifact"
	"fugue/internal/store"
	"fugue/internal/trafficepoch"
)

// Wait for ACKs on this exact shadow, but don't block ordinary publication
// for the full deployment timeout when a reader is unavailable.
func keepAppVersionShadowForRetryableAdmission(policy platformproducer.Policy, parent model.PlatformArtifact, shadow model.PlatformArtifactRelease, stage string, now time.Time) bool {
	if policy.Serving == nil || stage != store.PlatformReleaseStageTrafficCapabilityPending || shadow.ReleasedAt.IsZero() || shadow.ReleasedAt.After(now) {
		return false
	}
	version, err := platformconfig.AppVersionPublicationFromArtifact(parent)
	if err != nil || version == nil {
		return false
	}
	wait := time.Duration(min(policy.Serving.RolloutTimeoutSeconds, 2*policy.IntervalSeconds+30)) * time.Second
	return now.Before(shadow.ReleasedAt.Add(wait)) && version.ValidUntil.After(now.Add(appVersionRefreshBudget(policy)))
}

// A global ReleaseSet still needs the ordinary refresh and serving protocol.
// Require enough inherited life for both a failed rollout and a fresh ordinary
// successor before exposing a lease on the whole publication to consumers.
func appVersionRefreshBudget(p platformproducer.Policy) time.Duration {
	return time.Duration(max(3600, 2*p.Serving.RolloutTimeoutSeconds+p.RefreshSeconds+5*p.IntervalSeconds)) * time.Second
}

func appVersionProducerEligible(p platformproducer.Policy) bool {
	return p.Mode == "serving" && p.Serving != nil && !p.Serving.SinglePublication &&
		p.TargetScope == platformconfig.GlobalScopeKey && p.PublicationRole == "" &&
		p.InputSource == "business-static-intent" && p.DNSPolicyArtifactID != "" && p.RoutePlacementTransition == nil
}

func (s *Server) prepareProducedAppVersion(ctx context.Context, p platformproducer.Policy, authority model.PlatformArtifactRelease) (*platformconfig.CompileResult, platformCompilationSource) {
	var none platformCompilationSource
	if !appVersionProducerEligible(p) {
		return nil, none
	}
	ctx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	queue, err := s.store.RecentAppTrafficPublicationWork(ctx, time.Now().Add(-3*time.Minute))
	if err != nil {
		if !errors.Is(err, context.Canceled) && s.log != nil {
			s.log.Printf("app version producer queue unavailable: %v", err)
		}
		return nil, none
	}
	if len(queue) == 0 {
		return nil, none
	}
	// Multiple concurrent edits take the ordinary lane; no candidate can
	// continuously displace the pending global refresh.
	if len(queue) != 1 {
		return nil, none
	}
	w := queue[0]
	// Don't move the reader fence again for the same rejected revision.
	for _, channel := range []string{model.PlatformArtifactReleaseChannelShadow, model.PlatformArtifactReleaseChannelGray} {
		parent, _, found, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, channel)
		if err != nil {
			return nil, none
		}
		if found {
			version, err := platformconfig.AppVersionPublicationFromArtifact(parent)
			if err != nil || version != nil && version.TenantID == w.TenantID && version.AppID == w.AppID && version.Revision == w.Revision {
				return nil, none
			}
		}
	}
	out, source, err := s.compileProducedAppVersion(ctx, p, authority, w)
	if err != nil {
		if s.log != nil {
			s.log.Printf("app version producer fallback app=%s revision=%d reason=%v", w.AppID, w.Revision, err)
		}
		return nil, none
	}
	return out, source
}

func (s *Server) compileProducedAppVersion(ctx context.Context, p platformproducer.Policy, authority model.PlatformArtifactRelease, w store.AppTrafficShadowWork) (*platformconfig.CompileResult, platformCompilationSource, error) {
	var source platformCompilationSource
	fail := func(reason string) (*platformconfig.CompileResult, platformCompilationSource, error) {
		return nil, source, fmt.Errorf("app version: %s", reason)
	}
	app, rt, traffic, releases, err := s.store.CaptureAppTrafficShadow(ctx, w)
	if err != nil || !appTrafficShadowUsesLocalRuntime(app, rt) || appUsesKnownNonHTTPRouteProtocol(app) {
		return fail("current app runtime not eligible")
	}
	for _, target := range appTrafficShadowReleaseTargets(traffic, releases) {
		if target.RuntimeID != rt.ID {
			return fail("target runtime changed")
		}
	}
	base, err := s.readAppTrafficShadowBaseline(ctx, w)
	if err != nil {
		return nil, source, err
	}
	if len(base.Routes) == 0 || base.Parent.Metadata[platformproducer.PolicyReleaseMetadata] != authority.ID ||
		base.Parent.Metadata[platformproducer.StaticIntentIDMetadata] != p.StaticIntentArtifactID ||
		base.Parent.Metadata[platformproducer.StaticIntentDigestMetadata] != p.StaticIntentDigest ||
		base.Parent.Metadata[platformproducer.DNSPolicyIDMetadata] != p.DNSPolicyArtifactID ||
		base.Parent.Metadata[platformproducer.DNSPolicyDigestMetadata] != p.DNSPolicyDigest ||
		base.Parent.Metadata[platformproducer.OfflineRecoveryMetadata] != "" ||
		base.Parent.Metadata[platformconfig.AppVersionPublicationMetadata] != "" ||
		base.DNS.Lineage.CompilerVersion != platformconfig.CompactOnlyInputCompilerVersion {
		return fail("predecessor authority, recovery state or compiler differs")
	}
	if !s.appVersionReadersReady(base.Parent, base.Full.ID, time.Now().UTC()) {
		return fail("current serving DNS or Edge reader has no fresh application version capability")
	}
	intent, err := s.readAppTrafficShadowIntent(base.Route, base.DNS.Lineage)
	if err != nil {
		return nil, source, err
	}
	trafficProjection, err := platformconfig.ProjectPolicySnapshot(base.DNS.Policy, nil, []model.AppTrafficPolicy{traffic}, "app-version")
	if err != nil || len(trafficProjection.TrafficConstraints) != 1 {
		return fail("invalid traffic policy")
	}
	desired := trafficProjection.TrafficConstraints[0]
	// Check the current business route declarations without Kubernetes, Edge
	// or DNS fan-out. The candidate still carries only the exact scoped edit.
	current, err := s.projectPlatformIntentForProducer(ctx, platformProducerPrincipal(), p, false)
	if err != nil || !sameAppVersionDeclarations(intent, current.Intent, w) {
		return fail("application ingress declarations changed")
	}
	ref, _, err := platformconfig.HostedAddressAuthority(base.Parent)
	if err != nil {
		return fail("invalid hosted custody")
	}
	var custody *platformconfig.HostedAddressSource
	var snapshot platformconfig.RuntimeSnapshot
	var tls model.PlatformArtifact
	if ref != nil {
		// This conservative lane never changes an offline hold or borrows a
		// recovered membership observation from another release.
		policyInput, err := s.store.GetPlatformArtifact(p.DNSPolicyArtifactID)
		if err != nil || policyInput.ContentHash != p.DNSPolicyDigest || s.store.VerifyPlatformArtifactIntegrity(policyInput) != nil {
			return fail("pinned DNS policy unavailable")
		}
		static, err := s.loadStaticPlatformIntent(p.StaticIntentArtifactID, p.StaticIntentDigest)
		if err != nil {
			return fail("pinned static intent unavailable")
		}
		declared, err := platformproducer.DecodeProjectionPolicy(policyInput, static.Consumers, p.HostedZoneTemplates)
		if err != nil {
			return fail("signed offline holds unavailable")
		}
		holds := offlineHostedAddressHolds(declared.OfflineEdges)
		old, err := s.readHostedAddressSource(ctx, p, authority, holds)
		if err != nil || old.PriorTLS == nil || old.Authority.LKGID != base.LKG.ID ||
			old.Publication.ReleaseID != base.Release.ReleaseID || !slices.Equal(old.PriorHolds, holds) {
			return fail("current hosted custody unavailable")
		}
		custody, snapshot, tls = &old, old.PriorRuntime, *old.PriorTLS
		source.HostedSource = old.Publication
	} else {
		tls, err = s.consumerAssignmentChild(base.Parent, model.PlatformArtifactKindCaddyRouteConfig)
		if err != nil || tls.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(tls) != nil {
			return fail("signed TLS member unavailable")
		}
		if !s.validateReleaseSetReferences(base.Parent).Pass {
			return fail("predecessor composition unavailable")
		}
		snapshot, err = s.store.GetPlatformArtifactRuntimeInputContext(ctx, base.Parent)
		if err != nil {
			return fail("frozen runtime input unavailable")
		}
	}
	now := time.Now().UTC()
	expires := platformconfig.AppVersionEvidenceDeadline(snapshot, base.DNS.Policy, desired, base.LKG.ExpiresAt)
	if !expires.After(now.Add(appVersionRefreshBudget(p))) {
		return fail("inherited evidence cannot cover publication and ordinary refresh")
	}
	quality, err := s.store.GetPlatformArtifactQualityInputContext(ctx, base.DNSArtifact, nil)
	if err != nil {
		return fail("signed predecessor quality input unavailable")
	}
	snapshot, err = platformconfig.RestoreAppVersionQualityInput(snapshot, quality.DNSSelections, base.DNSArtifact)
	if err != nil {
		return nil, source, err
	}
	facts, err := s.captureAppTrafficReleaseFacts(ctx, app, traffic, releases, true)
	if err != nil {
		return fail("target workload evidence unavailable")
	}
	now = time.Now().UTC()
	epoch := edgeRouteDeploymentGeneration(app)
	routes, err := calculateAppTrafficShadow(app, traffic, base.Routes, facts, now)
	if err != nil || reflect.DeepEqual(routes, base.Routes) {
		return fail("no independently ready version delta")
	}
	proof, err := platformconfig.PlanAppVersionProofs(intent, base.Route, base.DNS, desired, rt.ID, epoch, base.Routes, routes)
	if err != nil || proof.DNSDelta == nil {
		return fail("paired DNS and Edge proof not isolated")
	}
	selection, err := platformconfig.AppVersionEdgeSelectionDigest(proof.Edge, routes)
	if err != nil {
		return nil, source, err
	}
	verifiedBase := routeartifact.AppVersionBase{Parent: base.Parent, Route: base.Route, DNS: base.DNSArtifact, Release: base.Full, LKG: base.LKG, Intent: intent}
	plan, err := routeartifact.SignAppVersionPlan(routeartifact.AppVersionPlan{
		Parent: base.Release, LKGID: base.LKG.ID, LKGEvidence: base.LKG.VerificationEvidenceHash,
		RouteDigest: base.Route.ContentHash, DNSDigest: base.DNSArtifact.ContentHash, Revision: w.Revision,
		Runtime: rt.ID, Epoch: epoch, Policy: desired, Routes: routes, DNS: *proof.DNSDelta, EdgeDigest: selection,
		ObservedAt: now, ExpiresAt: earlierAppTrafficTime(now.Add(time.Minute), expires),
	}, verifiedBase, s.bundleKeyring(), now)
	if err != nil {
		return nil, source, err
	}
	business, err := store.AppTrafficPublicationInputDigest(app, rt, traffic, releases)
	if err != nil {
		return nil, source, err
	}
	source.AppVersion, err = (platformconfig.AppVersionPublication{
		TenantID: w.TenantID, AppID: w.AppID, Revision: w.Revision, BusinessDigest: business,
		Predecessor: base.Release, LKGID: base.LKG.ID, LKGEvidence: base.LKG.VerificationEvidenceHash, ValidUntil: expires,
	}).Encode()
	if err != nil {
		return nil, source, err
	}
	source.PolicyReleaseID, source.StaticIntentID, source.StaticIntentDigest = authority.ID, p.StaticIntentArtifactID, p.StaticIntentDigest
	source.DNSPolicyID, source.DNSPolicyDigest = p.DNSPolicyArtifactID, p.DNSPolicyDigest
	source.SourceDigest, err = platformconfig.Digest([]string{platformconfig.AppVersionPublicationMetadata, authority.ID, plan.ContentHash, source.AppVersion})
	if err != nil {
		return nil, source, err
	}
	producerFacts := map[string]any{"configuration_producer": map[string]any{
		"policy_release_id": source.PolicyReleaseID, "source_digest": source.SourceDigest,
		"static_intent_artifact_id": source.StaticIntentID, "static_intent_digest": source.StaticIntentDigest,
		"dns_policy_artifact_id": source.DNSPolicyID, "dns_policy_digest": source.DNSPolicyDigest,
	}}
	before := platformconfig.CompileRequest{Intent: intent, Policy: base.DNS.Policy, RuntimeSnapshot: snapshot, OmitOriginalInput: true}
	compiled, err := platformconfig.CompileProducedAppVersionCandidate(before, base.Route, base.DNSArtifact, tls,
		desired, rt.ID, epoch, base.Routes, routes, facts, now, custody, producerFacts)
	if err != nil {
		return nil, source, err
	}
	if ctx.Err() != nil {
		return fail("capture budget exhausted")
	}
	return &compiled, source, nil
}

// This preflight is an optimization only. Admission still checks the exact
// candidate's signed membership and fresh executable capabilities in SQL.
func (s *Server) appVersionReadersReady(parent model.PlatformArtifact, release string, now time.Time) bool {
	sets, err := s.currentReleaseSetExpectations(parent)
	if err != nil || len(sets) != 3 {
		return false
	}
	for _, set := range sets {
		if set.ArtifactReleaseID != release {
			return false
		}
		facts, err := s.store.ListPlatformConsumers(set.ArtifactKind, set.ScopeKey)
		if err != nil {
			return false
		}
		binding := s.platformConvergenceBinding(set)
		if binding == nil {
			return false
		}
		state := platformcontrol.EvaluateConsumerConvergence(platformcontrol.ProjectExpectedConsumerOwners(set), facts, now, binding)
		if !state.Pass {
			return false
		}
		for _, member := range state.Assessments {
			if member.Required && (member.Observed == nil ||
				!slices.Contains(member.Observed.CompatibilityCapabilities, platformcontrol.AppVersionReleaseCapabilityV1)) {
				return false
			}
		}
	}
	return true
}

func sameAppVersionDeclarations(before, live platformconfig.PlatformIntent, w store.AppTrafficShadowWork) bool {
	type declarations struct {
		Routes []platformconfig.RouteIntent
		DNS    []platformconfig.DNSIntent
		TLS    []platformconfig.TLSIntent
	}
	app := func(a, t string) bool { return a == w.AppID && t == w.TenantID }
	capture := func(in platformconfig.PlatformIntent) declarations {
		var result declarations
		hosts := map[string]bool{}
		for _, r := range in.Routes {
			if !app(r.AppID, r.TenantID) {
				continue
			}
			hosts[r.Hostname] = true
			r.DeploymentGeneration = ""
			r.CacheNamespace = trafficepoch.CompileRouteBinding(trafficepoch.RouteBindingInput{AppID: r.AppID, CachePolicyID: r.CachePolicyID}).CacheNamespace
			result.Routes = append(result.Routes, r)
		}
		for _, r := range in.DNS {
			if app(r.AppID, r.TenantID) || hosts[r.Hostname] || r.Route != nil &&
				(slices.ContainsFunc(r.Route.Hostnames, func(host string) bool { return hosts[host] }) ||
					slices.ContainsFunc(r.Route.Bindings, func(b platformconfig.DNSRouteBinding) bool { return hosts[b.Hostname] })) {
				result.DNS = append(result.DNS, r)
			}
		}
		for _, r := range in.TLS {
			if hosts[r.Hostname] {
				result.TLS = append(result.TLS, r)
			}
		}
		return result
	}
	old, now := capture(before), capture(live)
	return len(old.Routes) != 0 && reflect.DeepEqual(old, now)
}
