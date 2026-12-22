package api

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/materialization"
	"fugue/internal/store"
)

type hostedCapturePlan struct {
	selected model.PlatformArtifactRelease
	producer string
	phase    string
	hosts    []string
	external []string
	managed  []string
}

// Discovery is cheap and does not authorize compilation. Don't read the full
// operational input twice on every unchanged-source poll or for unrelated
// scopes. Promotions, verifications and repairs of pending releases precede
// this new-input boundary.
func (s *Server) discoverHostedCapture(policy platformproducer.Policy, p platformIntentProjectionResponse) (hostedCapturePlan, error) {
	var plan hostedCapturePlan
	if policy.InputSource != "business-static-intent" || policy.Mode != "serving" || policy.TargetScope != platformconfig.GlobalScopeKey || policy.PublicationRole != "" || policy.DNSPolicyArtifactID == "" {
		return plan, nil
	}
	parent, full, ok, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, policy.TargetScope, "full")
	if err != nil || !ok {
		return plan, err
	}
	hint, err := s.hostedDiscovery.Pending(parent, p.Intent, func(generation string) (model.PlatformArtifact, error) {
		return s.store.GetPlatformArtifactByIdentity(model.PlatformArtifactKindPlatformIntent, platformconfig.GlobalScopeKey, generation)
	}, s.store.VerifyPlatformArtifactIntegrity)
	if err != nil {
		return plan, err
	}
	external := hint.External
	if len(external)+len(hint.Managed) > 0 {
		plan = hostedCapturePlan{selected: full, phase: "external", external: external, managed: hint.Managed}
	}
	ref, _, err := platformconfig.HostedAddressAuthority(parent)
	if err != nil {
		return plan, err
	}
	if ref != nil {
		phase := "retained"
		if raw := parent.Metadata[store.HostedSuccessorMetadata]; raw != "" {
			// A verified phase is a new actionable input even when the
			// business edit is unchanged. Do not immediately reuse its old
			// shadow instead of moving to paths or releasing deferred B.
			phase = "after-scoped/" + full.ID
		}
		return hostedCapturePlan{selected: full, producer: parent.Metadata[platformproducer.PolicyReleaseMetadata], phase: phase, external: external, managed: hint.Managed}, nil
	}
	if len(p.hostedAddressHolds) == 0 {
		return plan, nil
	}
	if !slices.ContainsFunc(p.Intent.DNS, func(d platformconfig.DNSIntent) bool {
		return d.Type == "FUGUE_ROUTE" && d.Route != nil && d.Route.ManagedHost
	}) {
		return plan, nil
	}
	dns, err := s.consumerAssignmentChild(parent, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil {
		return plan, err
	}
	previous, err := platformconfig.DecodeDNSArtifact(dns)
	if err != nil {
		return plan, err
	}
	hosts := platformconfig.NewHostedPathReservationHosts(previous, p.Intent, p.hostedAddressHolds)
	if len(hosts) > 0 {
		return hostedCapturePlan{selected: full, phase: "initial", hosts: slices.Sorted(maps.Keys(hosts)), external: external, managed: hint.Managed}, nil
	}
	return plan, nil
}

func (p hostedCapturePlan) sourceDigest(ordinary string) (string, error) {
	if len(p.managed) > 0 {
		return platformconfig.Digest([]any{"scoped-managed-paths/v1", ordinary, p.phase, p.selected.ID, p.hosts, p.external, p.managed})
	}
	if len(p.external) > 0 {
		contract := "scoped-external-target/v1"
		if p.phase == "initial" {
			contract += "/ordinary-baseline-refresh-v1"
		} else if p.phase == "external" {
			contract += "/independent-ordinary-baseline-v1"
		}
		return platformconfig.Digest([]any{contract, ordinary, p.phase, p.selected.ID, p.hosts, p.external})
	}
	if p.phase == "" {
		return ordinary, nil
	}
	if p.phase == "initial" {
		// Only a pending root-to-path transition gets a new compilation
		// contract. Do not churn unrelated steady-state or Cell captures.
		return platformconfig.Digest(struct {
			Source, Phase, Contract, SelectedFull string
			Hosts                                 []string
		}{ordinary, p.phase, platformconfig.HostedProposalSchema + "/ordinary-baseline-refresh-v1", p.selected.ID, p.hosts})
	}
	return platformconfig.Digest(struct {
		Source, Phase string
		Hosts         []string
	}{ordinary, p.phase, p.hosts})
}

// A domain program is bound to the exact selected full. An ordinary baseline
// renewal is not a new business input solely because that full got a new ID.
// Keep the scheduling key separate from the source/parent CAS and failed
// candidate identity. Never reuse a historical reservation or scoped phase.
const isolatedBaselineInput = materialization.IsolatedBaselineInput

func (p hostedCapturePlan) ordinaryPathOffers() bool {
	return (p.phase == "external" || p.phase == "retained") && len(p.managed)+len(p.external) > 0
}

func isolatedBaselineDigest(req platformconfig.CompileRequest, authority, compiler string, holds []platformconfig.HostedAddressHold) (string, error) {
	// Hash the isolation result, not the pending business paths. A second
	// edit on A, or an offer rebound to another full, isn't a change to B.
	p := platformIntentProjectionResponse{Intent: req.Intent, Policy: req.Policy, RuntimeSnapshot: req.RuntimeSnapshot}
	input, err := platformProducerSourceDigest(p, authority)
	if err != nil {
		return "", err
	}
	return platformconfig.Digest([]any{isolatedBaselineInput, compiler, input, holds})
}

func sameHostedBaseline(p hostedCapturePlan, input string, current model.PlatformArtifact, owned bool, released, expires, now time.Time, interval, refresh time.Duration) bool {
	return owned && input != "" && current.ID != "" && current.ID == p.selected.ArtifactID &&
		current.Metadata[isolatedBaselineInput] == input && !released.After(now) && now.Before(released.Add(refresh)) &&
		expires.After(now.Add(interval))
}

// This is a read, not a publication or an acknowledgement. Check the source
// policy and each child through their real selected full, the positive LKG and
// the same scoped producer selection used by the independent DNS producer.
// No redacted diagnostic GET, unverified rollback or guessed physical IP can
// be an input to a route-only publication.
func (s *Server) readHostedAddressSource(ctx context.Context, policy platformproducer.Policy, authority model.PlatformArtifactRelease, effective []platformconfig.HostedAddressHold) (platformconfig.HostedAddressSource, error) {
	return s.readHostedAddressSourceWith(ctx, policy, authority, effective, s.observeRetainedTrafficSource)
}

func (s *Server) readHostedAddressSourceWith(ctx context.Context, policy platformproducer.Policy, authority model.PlatformArtifactRelease, effective []platformconfig.HostedAddressHold, observe trafficSourceObservation) (platformconfig.HostedAddressSource, error) {
	return s.readHostedAddressSourceFor(ctx, policy, authority, effective, observe, false, nil)
}

func (s *Server) hostedPriorPolicy(parent model.PlatformArtifact, policy platformproducer.Policy, static platformproducer.StaticIntentInput) (model.PlatformArtifact, platformproducer.ProjectionPolicyInput, error) {
	input, err := s.store.GetPlatformArtifact(parent.Metadata[platformproducer.DNSPolicyIDMetadata])
	if err != nil || input.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || input.ScopeKey != policy.TargetScope ||
		input.ContentHash != parent.Metadata[platformproducer.DNSPolicyDigestMetadata] || input.Status != model.PlatformArtifactStatusValidated ||
		s.store.VerifyPlatformArtifactIntegrity(input) != nil {
		return model.PlatformArtifact{}, platformproducer.ProjectionPolicyInput{}, errors.New("hosted address predecessor DNS policy is not trusted")
	}
	previous, err := platformproducer.DecodeProjectionPolicy(input, static.Consumers, policy.HostedZoneTemplates)
	return input, previous, err
}

// A new policy must first inherit the existing reservations with the same
// exclusions. Only suppress observations for this capture. Once full selects
// its DNS input, ordinary admission evaluates the original checkpoints again.
func (s *Server) deferredHostedRecoveries(policy platformproducer.Policy, static platformproducer.StaticIntentInput, input *platformproducer.ProjectionPolicyInput) ([]platformproducer.OfflineEdge, error) {
	if input == nil || len(input.OfflineEdges) == 0 || policy.TargetScope != platformconfig.GlobalScopeKey || policy.Mode != "serving" || policy.PublicationRole != "" {
		return nil, nil
	}
	parent, _, found, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, policy.TargetScope, model.PlatformArtifactReleaseChannelFull)
	if err != nil || !found || parent.Metadata[platformproducer.DNSPolicyIDMetadata] == policy.DNSPolicyArtifactID {
		return nil, err
	}
	ref, _, err := platformconfig.HostedAddressAuthority(parent)
	if err != nil || ref == nil {
		return nil, err
	}
	if err := s.store.VerifyPlatformArtifactIntegrity(parent); err != nil {
		return nil, err
	}
	_, previous, err := s.hostedPriorPolicy(parent, policy, static)
	if err != nil || reflect.DeepEqual(previous.OfflineEdges, input.OfflineEdges) {
		return nil, err
	}
	_, required, err := platformproducer.OfflineHandoffHolds(parent, previous.OfflineEdges, input.OfflineEdges)
	return required, err
}

func (s *Server) readHostedAddressSourceFor(ctx context.Context, policy platformproducer.Policy, authority model.PlatformArtifactRelease, effective []platformconfig.HostedAddressHold, observe trafficSourceObservation, handoff bool, rollback *store.OfflineRollback) (platformconfig.HostedAddressSource, error) {
	var out platformconfig.HostedAddressSource
	bad := errors.New("hosted DNS reservation requires current verified global producer, full and physical input")
	if policy.TargetScope != platformconfig.GlobalScopeKey || policy.Mode != "serving" || policy.PublicationRole != "" || policy.InputSource != "business-static-intent" || authority.ID == "" || authority.FencingToken < 1 {
		return out, bad
	}
	old, err := s.readBoundTrafficSource(ctx, policy.TargetScope, observe)
	if err != nil {
		return out, err
	}
	producer, active, ok, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, model.PlatformArtifactReleaseChannelShadow)
	if err != nil || !ok || producer.ID != authority.ArtifactID || active.ID != authority.ID || active.FencingToken != authority.FencingToken ||
		s.store.VerifyPlatformArtifactIntegrity(producer) != nil ||
		old.parent.Metadata[platformproducer.StaticIntentIDMetadata] != policy.StaticIntentArtifactID || old.parent.Metadata[platformproducer.StaticIntentDigestMetadata] != policy.StaticIntentDigest {
		return out, bad
	}
	if !handoff && (old.parent.Metadata[platformproducer.PolicyReleaseMetadata] != active.ID ||
		old.parent.Metadata[platformproducer.DNSPolicyIDMetadata] != policy.DNSPolicyArtifactID || old.parent.Metadata[platformproducer.DNSPolicyDigestMetadata] != policy.DNSPolicyDigest) {
		return out, bad
	}
	decoded, err := platformproducer.Decode(producer)
	if err != nil {
		return out, bad
	}
	left, e1 := platformconfig.Digest(decoded)
	right, e2 := platformconfig.Digest(policy)
	if e1 != nil || e2 != nil || left != right {
		return out, bad
	}
	input, err := s.store.GetPlatformArtifact(policy.DNSPolicyArtifactID)
	if err != nil || input.ContentHash != policy.DNSPolicyDigest || input.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(input) != nil {
		return out, bad
	}
	static, err := s.loadStaticPlatformIntent(policy.StaticIntentArtifactID, policy.StaticIntentDigest)
	if err != nil {
		return out, err
	}
	projected, err := platformproducer.DecodeProjectionPolicy(input, static.Consumers, policy.HostedZoneTemplates)
	if err != nil {
		return out, err
	}
	priorInput, priorPolicy := input, projected
	if handoff {
		// Recovery evidence is bound to the hold's declaration digest. Replay
		// the predecessor against its own signed input, not the successor.
		priorInput, priorPolicy, err = s.hostedPriorPolicy(old.parent, policy, static)
		if err != nil {
			return out, err
		}
	}
	previous, err := platformproducer.PublicationOfflineHolds(old.parent, priorPolicy.OfflineEdges)
	if err != nil {
		return out, err
	}
	holds := func(v []platformproducer.OfflineEdge) []platformconfig.HostedAddressHold {
		out := make([]platformconfig.HostedAddressHold, 0, len(v))
		for _, h := range v {
			out = append(out, platformconfig.HostedAddressHold{EdgeID: h.EdgeID, EdgeGroupID: h.EdgeGroupID, Address: h.PublicIPv4})
		}
		return out
	}
	known := map[platformconfig.HostedAddressHold]bool{}
	for _, h := range holds(projected.OfflineEdges) {
		known[h] = true
	}
	for _, h := range effective {
		if !known[h] {
			return out, bad
		}
		delete(known, h)
	}
	dns, err := s.consumerAssignmentChild(old.parent, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil || dns.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(dns) != nil {
		return out, bad
	}
	tls, err := s.consumerAssignmentChild(old.parent, model.PlatformArtifactKindCaddyRouteConfig)
	if err != nil || tls.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(tls) != nil {
		return out, bad
	}
	payload, err := platformconfig.DecodeDNSArtifact(dns)
	if err != nil {
		return out, err
	}
	pRef, pDigest, e := platformconfig.HostedAddressAuthority(old.parent)
	dRef, dDigest, f := platformconfig.HostedAddressAuthority(dns)
	if e != nil || f != nil || pDigest != dDigest || (pRef == nil) != (len(old.snapshot.HostedAddressReservations) == 0) {
		return out, bad
	}
	if pRef != nil {
		d, err := platformconfig.Digest(old.snapshot.HostedAddressReservations)
		if err != nil || d != pDigest || dRef == nil || *pRef != *dRef {
			return out, bad
		}
		for _, r := range old.snapshot.HostedAddressReservations {
			if r.Source != *pRef {
				return out, bad
			}
		}
	}
	pin := platformconfig.PreviousTrafficPublicationReference{ReleaseSetID: old.parent.ID, ReleaseSetDigest: old.parent.ContentHash, ReleaseID: old.release.ID, FencingToken: old.release.FencingToken, RouteArtifactID: old.route.ID, RouteArtifactDigest: old.route.ContentHash, TLSArtifactID: tls.ID, TLSArtifactDigest: tls.ContentHash, DNSArtifactID: dns.ID, DNSArtifactDigest: dns.ContentHash}
	if pin.Validate() != nil {
		return out, bad
	}
	selections := []store.PlatformInputReadSelection{
		{ArtifactID: producer.ID, ContentHash: producer.ContentHash, ReleaseID: active.ID},
		{ArtifactID: old.parent.ID, ContentHash: old.parent.ContentHash, ReleaseID: old.release.ID, LKGKind: old.lkg.ArtifactKind, LKGScope: old.lkg.ScopeKey, LKG: &old.lkg},
		{ArtifactID: input.ID, ContentHash: input.ContentHash}, {ArtifactID: dns.ID, ContentHash: dns.ContentHash}, {ArtifactID: tls.ID, ContentHash: tls.ContentHash},
	}
	if priorInput.ID != input.ID {
		selections = append(selections, store.PlatformInputReadSelection{ArtifactID: priorInput.ID, ContentHash: priorInput.ContentHash})
	}
	err = s.store.CheckPlatformInputRead(ctx, selections)
	if err != nil {
		return out, fmt.Errorf("hosted address input read validation: %w", err)
	}
	if !old.lkg.ExpiresAt.After(time.Now()) || ctx.Err() != nil {
		return out, bad
	}
	validate := s.store.ValidateDNSProducerSelection
	if handoff {
		validate = s.store.ValidateHostedFleetHandoffSelection
	}
	if rollback != nil {
		if handoff || !rollback.Matches(old.release, old.lkg) {
			return out, bad
		}
		// The dedicated read already checked both selected lanes together.
		// CheckPlatformInputRead above rechecks the live release and LKG.
	} else if err = validate(ctx, model.PlatformPublicationPrecondition{ArtifactID: producer.ID, ContentHash: producer.ContentHash, ReleaseID: active.ID, FencingToken: active.FencingToken}, model.PlatformPublicationPrecondition{ArtifactID: old.parent.ID, ContentHash: old.parent.ContentHash, ReleaseID: old.release.ID, FencingToken: old.release.FencingToken}); err != nil {
		return out, fmt.Errorf("hosted address producer release %s and full release %s selection: %w", active.ID, old.release.ID, err)
	}
	return platformconfig.HostedAddressSource{Publication: pin, PriorIntent: old.intent, Prior: payload, PriorRuntime: old.snapshot, PriorRoute: &old.route, PriorTLS: &tls,
		Authority:          platformconfig.HostedProposalAuthority{Producer: model.PlatformPublicationPrecondition{ArtifactID: producer.ID, ContentHash: producer.ContentHash, ReleaseID: active.ID, FencingToken: active.FencingToken}, LKGID: old.lkg.ID, EvidenceHash: old.lkg.VerificationEvidenceHash, ExpiresAt: old.lkg.ExpiresAt},
		PriorDNSSelections: old.snapshot.DNSSelections, Inherited: old.snapshot.HostedAddressReservations, PriorHolds: holds(previous), EffectiveHolds: effective}, nil
}

// A complete gray can legitimately displace all live full receipts. Only
// use its own fresh evidence to authorize recapturing the SAME ordinary
// reservation baseline. It never becomes a verified full or a recovery point.
func (s *Server) canRefreshReplicaBaseline(ctx context.Context, policy platformproducer.Policy, authority string, prior platformconfig.PreviousTrafficPublicationReference) (bool, error) {
	state, err := s.producedTrafficState(policy.TargetScope)
	if err != nil || !state.hasGray || !state.hasFull || state.full.ID != prior.ReleaseID || state.full.ArtifactID != prior.ReleaseSetID || state.full.FencingToken != prior.FencingToken || state.fullArtifact.ContentHash != prior.ReleaseSetDigest {
		return false, err
	}
	trial := state.grayArtifact
	ref, _, err := platformconfig.HostedAddressAuthority(trial)
	if err != nil || ref == nil || *ref != prior || !platformproducer.ValidDigest(trial.Metadata[isolatedBaselineInput]) {
		return false, err
	}
	stale, err := s.pendingRouteIntentChange(ctx, policy, authority, state)
	if err != nil || !stale {
		return false, err
	}
	before, err := s.consumerAssignmentChild(state.fullArtifact, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil {
		return false, err
	}
	next, err := s.consumerAssignmentChild(trial, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil {
		return false, err
	}
	if platformconfig.ValidateHostedFleetHandoffTransition(before, next) != nil {
		return false, nil
	}
	return s.replicaCohortConverged(ctx, state)
}

func (s *Server) replicaCohortConverged(ctx context.Context, state producedTrafficState) (bool, error) {
	full, err := s.currentReleaseSetExpectations(state.fullArtifact)
	if err != nil {
		return false, err
	}
	trial, err := s.currentReleaseSetExpectations(state.grayArtifact)
	if err != nil {
		return false, err
	}
	if !sameRequiredReaders(full, trial) {
		return false, nil
	}
	return s.validateReleaseSetConvergence(ctx, state.grayArtifact).Pass, nil
}

// Compare immutable reader identities and contracts, excluding only the
// generation and deadlines which are independently evaluated for each set.
func sameRequiredReaders(full, trial []model.PlatformExpectedConsumerSet) bool {
	if len(full) == 0 || len(full) != len(trial) {
		return false
	}
	members := func(set model.PlatformExpectedConsumerSet) []model.PlatformExpectedConsumer {
		readers := slices.Clone(platformcontrol.ProjectExpectedConsumerOwners(set).Consumers)
		for i := range readers {
			readers[i].ExpectedGeneration = ""
			readers[i].HeartbeatDeadline = time.Time{}
			readers[i].ConvergenceDeadline = time.Time{}
		}
		return readers
	}
	byKind := make(map[string]model.PlatformExpectedConsumerSet, len(full))
	for _, old := range full {
		if old.TopologyRevision == "" || old.RequiredCardinality == 0 || old.RequiredCardinality != len(old.Consumers) || old.OptionalCardinality != 0 {
			return false
		}
		byKind[old.ArtifactKind] = old
	}
	for _, next := range trial {
		old, found := byKind[next.ArtifactKind]
		if !found || old.ScopeKey != next.ScopeKey || old.TopologyRevision != next.TopologyRevision || old.RequiredCardinality != next.RequiredCardinality || next.OptionalCardinality != 0 || !reflect.DeepEqual(members(old), members(next)) {
			return false
		}
		delete(byKind, next.ArtifactKind)
	}
	return len(byKind) == 0
}
