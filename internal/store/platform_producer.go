package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

type PlatformProducerInputs struct {
	Intent model.PlatformArtifact
	Policy model.PlatformArtifact
}

// EnsurePlatformProducerInputs validates deterministic drafts and retains the original author on replay.
func (s *Store) EnsurePlatformProducerInputs(ctx context.Context, compiled platformconfig.CompileResult, principal model.Principal) (PlatformProducerInputs, error) {
	inputs := []model.PlatformArtifact{compiled.IntentArtifact, compiled.PolicyArtifact}
	for i, a := range inputs {
		if err := ctx.Err(); err != nil {
			return PlatformProducerInputs{}, err
		}
		a.CreatedByType, a.CreatedByID = principal.ActorType, principal.ActorID
		_, scope := NormalizePlatformArtifactScope(a.Scope)
		if existing, err := s.GetPlatformArtifactByIdentity(a.ArtifactKind, scope, a.Generation); err == nil {
			if existing.ArtifactKind != a.ArtifactKind || existing.ScopeKey != a.Scope.Key {
				return PlatformProducerInputs{}, ErrConflict
			}
			// Preserve the first creator. Ensure still compares every immutable
			// content/metadata field and verifies the stored artifact's signature.
			a.CreatedByType, a.CreatedByID = existing.CreatedByType, existing.CreatedByID
		} else if !errors.Is(err, ErrNotFound) {
			return PlatformProducerInputs{}, err
		}
		stored, _, err := s.EnsurePlatformArtifactContext(ctx, a)
		if err != nil {
			return PlatformProducerInputs{}, err
		}
		inputs[i], err = s.ValidatePlatformArtifactContext(ctx, stored.ID, []model.PlatformArtifactValidationResult{{Name: "platform_config.producer_input", Pass: true, Severity: model.RobustnessSeverityBlockPublish, Message: "deterministic compiler input validated"}})
		if err != nil {
			return PlatformProducerInputs{}, err
		}
	}
	return PlatformProducerInputs{Intent: inputs[0], Policy: inputs[1]}, nil
}

func (s *Store) PreservePlatformArtifactCreator(a *model.PlatformArtifact) error {
	_, scope := NormalizePlatformArtifactScope(a.Scope)
	existing, err := s.GetPlatformArtifactByIdentity(a.ArtifactKind, scope, a.Generation)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.ArtifactKind != a.ArtifactKind || existing.ScopeKey != scope {
		return ErrConflict
	}
	a.CreatedByType, a.CreatedByID = existing.CreatedByType, existing.CreatedByID
	return nil
}

type platformProducerReleaseGuard struct {
	PolicyReleaseID       string
	PreviousReleaseID     string
	Phase                 string
	BaselineArtifactID    string
	PreviousFullReleaseID string
	FailedReleaseID       string
	ObsoleteGrayHash      string
	ReboundOriginHash     string
	// Set only in a local copy after locking the actual changing apps.
	replacedIntentGrayID string
}

func (s *Store) ReleaseProducedPlatformArtifact(id, policyReleaseID, previousReleaseID string, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	return s.ReleaseProducedPlatformArtifactContext(context.Background(), id, policyReleaseID, previousReleaseID, principal)
}

func (s *Store) ReleaseProducedPlatformArtifactContext(ctx context.Context, id, policyReleaseID, previousReleaseID string, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	req, guard := producedShadowIntent(id, policyReleaseID, previousReleaseID)
	return s.releasePlatformArtifact(ctx, id, req, principal, guard)
}

func (s *Store) ReleaseProducedTrafficArtifact(id, policyReleaseID, channel, previousReleaseID, previousFullReleaseID, baselineArtifactID, canaryRef string, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	return s.ReleaseProducedTrafficArtifactContext(context.Background(), id, policyReleaseID, channel, previousReleaseID, previousFullReleaseID, baselineArtifactID, canaryRef, principal)
}

func (s *Store) ReleaseProducedTrafficArtifactContext(ctx context.Context, id, policyReleaseID, channel, previousReleaseID, previousFullReleaseID, baselineArtifactID, canaryRef string, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	req, guard, err := producedTrafficIntent(id, policyReleaseID, channel, previousReleaseID, previousFullReleaseID, baselineArtifactID, canaryRef)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.releasePlatformArtifact(ctx, id, req, principal, guard)
}

func validateProducerPolicyPublication(a model.PlatformArtifact, channel string) error {
	// Applies to both release and rollback in the file and SQL stores,
	// including shadow, idempotent retries and administrative overrides.
	if app, err := platformconfig.AppVersionPublicationFromArtifact(a); err != nil || app != nil && !app.ValidUntil.After(time.Now()) {
		return fmt.Errorf("%w: application version evidence expired or invalid", ErrConflict)
	}
	if a.ArtifactKind == model.PlatformArtifactKindHostedPathProposal {
		return fmt.Errorf("%w: compiler proposal has no publication lane", ErrConflict)
	}
	if a.ScopeKey == platformproducer.InputDeferralScope {
		if _, err := platformproducer.DecodeInputDeferral(a); err != nil || channel != model.PlatformArtifactReleaseChannelShadow {
			return fmt.Errorf("%w: input deferral requires valid shadow publication", ErrConflict)
		}
		return nil
	}
	if a.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || !platformproducer.IsPolicyScope(a.ScopeKey) {
		return nil
	}
	if _, err := platformproducer.Decode(a); err != nil || channel != model.PlatformArtifactReleaseChannelShadow {
		return fmt.Errorf("%w: producer policy requires valid shadow publication", ErrConflict)
	}
	return nil
}

func validateProducerStaticSources(state *storeProjection, parent model.PlatformArtifact, policy platformproducer.Policy, keys bundleauth.Keyring) error {
	index := platformArtifactIndex(state.PlatformArtifacts, policy.StaticIntentArtifactID)
	if index < 0 {
		return ErrConflict
	}
	base := state.PlatformArtifacts[index]
	if base.ID != policy.StaticIntentArtifactID || base.ContentHash != policy.StaticIntentDigest || base.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(base, keys).Pass || parent.Metadata[platformproducer.StaticIntentIDMetadata] != base.ID || parent.Metadata[platformproducer.StaticIntentDigestMetadata] != base.ContentHash {
		return ErrConflict
	}
	static, err := platformproducer.DecodeStaticIntent(base)
	if err != nil {
		return ErrConflict
	}
	if policy.RequireApplicationDomains && static.ApplicationDomains == nil {
		return ErrConflict
	}
	var projectionPolicy *platformproducer.ProjectionPolicyInput
	if policy.DNSPolicyArtifactID != "" {
		index := platformArtifactIndex(state.PlatformArtifacts, policy.DNSPolicyArtifactID)
		if index < 0 {
			return ErrConflict
		}
		a := state.PlatformArtifacts[index]
		if a.ID != policy.DNSPolicyArtifactID || a.ContentHash != policy.DNSPolicyDigest || a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass || parent.Metadata[platformproducer.DNSPolicyIDMetadata] != a.ID || parent.Metadata[platformproducer.DNSPolicyDigestMetadata] != a.ContentHash {
			return ErrConflict
		}
		input, err := platformproducer.DecodeProjectionPolicy(a, static.Consumers, policy.HostedZoneTemplates)
		if err != nil {
			return ErrConflict
		}
		projectionPolicy = &input
		if policy.Mode == "serving" && policy.PublicationRole != platformconfig.PublicationRoleCellRoutes && input.DNSPlacementMode != platformconfig.DNSPlacementConsumerReadiness {
			return ErrConflict
		}
		if policy.RequireDNSQueryPolicy && input.DNSQueryPolicy == nil {
			return ErrConflict
		}
		if _, present, err := input.RouteDefaults(); err != nil || policy.RequireRouteDefaults && !present {
			return ErrConflict
		}
	} else if len(static.Consumers) > 0 || parent.Metadata[platformproducer.DNSPolicyIDMetadata] != "" || parent.Metadata[platformproducer.DNSPolicyDigestMetadata] != "" {
		return ErrConflict
	}
	if err := platformproducer.ValidatePinnedSources(policy, static, projectionPolicy); err != nil {
		return ErrConflict
	}
	if policy.AuthorityCellID != "" {
		topology, err := platformconfig.TrafficConsumersFromRelease(parent)
		if err != nil || topology == nil || topology.PublicationRole != policy.PublicationRole || topology.AuthorityCellID != policy.AuthorityCellID || projectionPolicy == nil || parent.Metadata["consumer_topology_digest"] != projectionPolicy.ConsumerTopologyDigest {
			return ErrConflict
		}
	}
	return nil
}

func producerRecoveryPhase(guard *platformProducerReleaseGuard) bool {
	return guard.Phase == "rollback" || guard.Phase == "verify-recovery"
}

func validateProducerReleaseGuardWithTrace(state *storeProjection, parent model.PlatformArtifact, req model.PlatformArtifactReleaseRequest, principal model.Principal, keys bundleauth.Keyring, guard *platformProducerReleaseGuard, trace *platformProducerGuardTrace) error {
	if guard == nil {
		if _, marked := parent.Metadata[platformproducer.OfflinePredecessorMetadata]; marked && req.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow {
			return ErrConflict
		}
		return rejectUnboundHostedPublication(parent, req.ReleaseChannel)
	}
	trace.advance(producerGuardParent)
	if guard.Phase == "rollback" {
		i := platformArtifactReleaseIndex(state.PlatformArtifactReleases, guard.FailedReleaseID)
		if i < 0 {
			return ErrConflict
		}
		req.ReleaseChannel = state.PlatformArtifactReleases[i].ReleaseChannel
	}
	if (guard.Phase == "" && req.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow) || parent.ArtifactKind != model.PlatformArtifactKindReleaseSet || principal.ActorType != model.ActorTypeBootstrap || principal.ActorID != platformproducer.Actor || guard.PolicyReleaseID == "" || (!producerRecoveryPhase(guard) && parent.Metadata[platformproducer.PolicyReleaseMetadata] != guard.PolicyReleaseID) || parent.Metadata[platformproducer.SourceDigestMetadata] == "" || (guard.Phase != "rollback" && (parent.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(parent, keys).Pass)) {
		return ErrConflict
	}
	trace.advance(producerGuardPolicy)
	policyScope, err := platformproducer.PolicyScopeForTarget(parent.ScopeKey)
	if err != nil {
		return ErrConflict
	}
	policyLaneKey := platformsafety.ReleaseLaneKey(model.PlatformArtifactKindPolicySnapshot, policyScope, model.PlatformArtifactReleaseChannelShadow)
	policyLane, ok := platformReleaseLaneByKey(state.PlatformReleaseLanes, policyLaneKey)
	if !ok || policyLane.Frozen || policyLane.ActiveReleaseID != guard.PolicyReleaseID {
		return ErrConflict
	}
	var policyRelease model.PlatformArtifactRelease
	for _, release := range state.PlatformArtifactReleases {
		if release.ID == guard.PolicyReleaseID {
			policyRelease = release
			break
		}
	}
	index := platformArtifactIndex(state.PlatformArtifacts, policyRelease.ArtifactID)
	if index < 0 || policyRelease.Status != model.PlatformArtifactReleaseStatusActive || policyRelease.LaneKey != policyLaneKey || policyRelease.FencingToken != policyLane.FencingToken || policyRelease.FencingToken <= 0 || policyRelease.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || policyRelease.ScopeKey != policyScope || policyRelease.ReleaseChannel != "shadow" {
		return ErrConflict
	}
	artifact := state.PlatformArtifacts[index]
	policy, err := platformproducer.Decode(artifact)
	if err != nil || policy.TargetScope != parent.ScopeKey || (policy.Mode != "shadow" && policy.Mode != "serving") || policyRelease.Generation != artifact.Generation || artifact.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(artifact, keys).Pass {
		return ErrConflict
	}
	// Recovery authorizes only the separately verified baseline. A broken
	// candidate or revoked source cannot block undoing its publication.
	if !producerRecoveryPhase(guard) {
		if policy.InputSource == platformproducer.DNSProducerInputSource {
			trace.advance(producerGuardSourceAuthority)
			if err := validateDNSProducerPolicySelection(stateDNSRouteSourceReader(state), policy.DNSSource.ProducerPolicy, keys); err != nil {
				return err
			}
		}
		if policy.InputSource == "business-static-intent" {
			trace.advance(producerGuardStaticSources)
			if err := validateProducerStaticSources(state, parent, policy, keys); err != nil {
				return err
			}
		} else if parent.Metadata[platformproducer.StaticIntentIDMetadata] != "" || parent.Metadata[platformproducer.StaticIntentDigestMetadata] != "" || parent.Metadata[platformproducer.DNSPolicyIDMetadata] != "" || parent.Metadata[platformproducer.DNSPolicyDigestMetadata] != "" {
			return ErrConflict
		}
		trace.advance(producerGuardComposition)
		ids, idsOK := parent.Content["artifact_ids"].([]any)
		kinds, kindsOK := parent.Content["artifact_kinds"].([]any)
		_, compositionErr := platformconfig.ValidateReleaseComposition(parent)
		if !idsOK || !kindsOK || compositionErr != nil {
			return ErrConflict
		}
		seen := map[string]bool{}
		for i, raw := range ids {
			trace.advance(producerGuardMemberIntegrity)
			id, ok := raw.(string)
			if !ok {
				return ErrConflict
			}
			index := platformArtifactIndex(state.PlatformArtifacts, id)
			if index < 0 {
				return ErrConflict
			}
			child := state.PlatformArtifacts[index]
			if seen[child.ArtifactKind] || kinds[i] != child.ArtifactKind || child.ScopeKey != parent.ScopeKey || child.Status != model.PlatformArtifactStatusValidated || child.Metadata["release_set_generation"] != parent.Generation || !platformsafety.EvaluateArtifactIntegrity(child, keys).Pass {
				return ErrConflict
			}
			for _, key := range []string{"intent_digest", "policy_digest", "compiler_version", "input_snapshot_digest", "intent_generation", "policy_generation"} {
				if parent.Metadata[key] == "" || child.Metadata[key] != parent.Metadata[key] {
					return ErrConflict
				}
			}
			if policy.InputSource == platformproducer.DNSProducerInputSource {
				trace.advance(producerGuardDNSOutput)
				if child.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle || platformproducer.ValidateDNSProducerOutputObserved(policy, child, trace.dnsOutputObserver()) != nil {
					return ErrConflict
				}
			}
			trace.advance(producerGuardCohort)
			if platformconfig.ValidateTrafficCohortProjection(parent, child) != nil {
				return ErrConflict
			}
			if policy.RoutePlacementTransition != nil {
				trace.advance(producerGuardRoutePlacement)
				var payload struct {
					Policy platformconfig.PolicySnapshot `json:"policy"`
				}
				raw, err := json.Marshal(child.Content)
				if err != nil || json.Unmarshal(raw, &payload) != nil || platformproducer.ValidateRoutePlacementOutput(policy, payload.Policy) != nil {
					return ErrConflict
				}
			}
			seen[child.ArtifactKind] = true
		}
	}

	if guard.Phase != "" {
		trace.advance(producerGuardServingPhase)
		if err := validateProducerServingPhase(state, parent, req, policy, keys, guard); err != nil {
			return err
		}
	}
	trace.advance(producerGuardLane)
	lane, found := platformReleaseLaneByKey(state.PlatformReleaseLanes, platformsafety.ReleaseLaneKey(parent.ArtifactKind, parent.ScopeKey, req.ReleaseChannel))
	if found && lane.Frozen {
		return ErrConflict
	}
	if lane.ActiveReleaseID != guard.PreviousReleaseID {
		for _, previous := range state.PlatformArtifactReleases {
			if found && previous.ID == lane.ActiveReleaseID && previous.ArtifactID == parent.ID && previous.Status == model.PlatformArtifactReleaseStatusActive && previous.FencingToken == lane.FencingToken && previous.IdempotencyKey == req.IdempotencyKey && req.IdempotencyKey != "" {
				return nil
			}
		}
		return ErrConflict
	}
	return nil
}

// Lock the producer policy scope before the target scope. Policy writers use
// the same scope lock; reading its lane first cannot deadlock against a writer.
func (s *Store) pgProducerReleaseGuard(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact, req model.PlatformArtifactReleaseRequest, principal model.Principal, guard *platformProducerReleaseGuard) error {
	_, appVersion := parent.Metadata[platformconfig.AppVersionPublicationMetadata]
	if appVersion && guard == nil {
		return ErrConflict
	}
	if _, claimed := parent.Metadata[HostedSuccessorMetadata]; claimed {
		if guard == nil || principal.ActorType != model.ActorTypeBootstrap || principal.ActorID != platformproducer.Actor ||
			parent.CreatedByType != principal.ActorType || parent.CreatedByID != principal.ActorID || s.VerifyPlatformArtifactIntegrity(parent) != nil {
			return ErrConflict
		}
		if err := pgCheckHostedSuccessor(ctx, tx, parent, guard); err != nil {
			return err
		}
	}
	if guard == nil {
		if _, marked := parent.Metadata[platformproducer.OfflinePredecessorMetadata]; marked && req.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow {
			return ErrConflict
		}
		return rejectUnboundHostedPublication(parent, req.ReleaseChannel)
	}
	trace := beginPlatformProducerGuardTrace(ctx)
	defer trace.finish()
	policyScope, err := platformproducer.PolicyScopeForTarget(parent.ScopeKey)
	if err != nil {
		return ErrConflict
	}
	state := &storeProjection{}
	for _, key := range []string{
		platformsafety.ReleaseLaneKey(model.PlatformArtifactKindPolicySnapshot, policyScope, model.PlatformArtifactReleaseChannelShadow),
		platformsafety.ReleaseLaneKey(parent.ArtifactKind, parent.ScopeKey, model.PlatformArtifactReleaseChannelShadow),
		platformsafety.ReleaseLaneKey(parent.ArtifactKind, parent.ScopeKey, model.PlatformArtifactReleaseChannelGray),
		platformsafety.ReleaseLaneKey(parent.ArtifactKind, parent.ScopeKey, model.PlatformArtifactReleaseChannelFull),
	} {
		lane, err := pgGetPlatformReleaseLaneForUpdate(ctx, tx, key)
		if err == ErrNotFound {
			continue
		}
		if err != nil {
			return err
		}
		state.PlatformReleaseLanes = append(state.PlatformReleaseLanes, lane)
		if lane.ActiveReleaseID != "" {
			r, err := pgGetPlatformArtifactRelease(ctx, tx, lane.ActiveReleaseID, false)
			if err != nil {
				return err
			}
			state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, r)
		}
	}
	trace.advance(producerGuardReadLKG)
	if guard.Phase != "" || appVersion {
		lkg, err := s.pgGetVerifiedPlatformLKGForUpdate(ctx, tx, parent.ArtifactKind, parent.ScopeKey, time.Now().UTC())
		if err != nil {
			return err
		}
		if lkg != nil {
			a, err := pgGetPlatformArtifactForUpdate(ctx, tx, lkg.ArtifactID, true)
			if err != nil {
				return err
			}
			r, err := pgGetPlatformArtifactRelease(ctx, tx, lkg.VerifiedByReleaseID, false)
			if err != nil {
				return err
			}
			state.PlatformArtifacts = append(state.PlatformArtifacts, a)
			state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, r)
			state.PlatformLKGSnapshots = append(state.PlatformLKGSnapshots, *lkg)
		}
	}
	trace.advance(producerGuardReadPolicy)
	release, err := pgGetPlatformArtifactRelease(ctx, tx, guard.PolicyReleaseID, false)
	if err != nil {
		return err
	}
	artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, release.ArtifactID, true)
	if err != nil {
		return err
	}
	state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, release)
	state.PlatformArtifacts = append(state.PlatformArtifacts, artifact)
	if producerRecoveryPhase(guard) {
		if err := validateProducerReleaseGuardWithTrace(state, parent, req, principal, s.platformArtifactSigningKeyring(), guard, trace); err != nil || guard.ReboundOriginHash == "" {
			return err
		}
		// Admission and recovery are distinct transactions. Re-read only the
		// candidate's route member and lock the matching release rows.
		return s.pgConfirmReboundReleaseOrigin(ctx, tx, parent)
	}
	policy, err := platformproducer.Decode(artifact)
	if err != nil {
		return ErrConflict
	}
	if guard.Phase == model.PlatformArtifactReleaseChannelGray && policy.Serving != nil && policy.Serving.SinglePublication {
		done, err := pgHasVerifiedProducerPublication(ctx, tx, parent.ScopeKey, guard.PolicyReleaseID)
		if err != nil {
			return err
		}
		if done {
			return ErrConflict
		}
	}
	trace.advance(producerGuardReadSources)
	if guard.Phase == model.PlatformArtifactReleaseChannelGray && (policy.PublicationRole == platformconfig.PublicationRoleCellRoutes || businessRouteProjection(policy)) {
		gray, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelGray)
		full, haveFull := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelFull)
		if ok && haveFull && gray.ArtifactID != parent.ID && gray.ReleasedAt.After(full.ReleasedAt) && gray.VerificationState == model.PlatformArtifactVerificationStateServingUnverified {
			old, err := pgGetPlatformArtifactForUpdate(ctx, tx, gray.ArtifactID, true)
			if err != nil {
				return err
			}
			state.PlatformArtifacts = append(state.PlatformArtifacts, old)
		}
	}
	if policy.StaticIntentArtifactID != "" {
		base, err := pgGetPlatformArtifactForUpdate(ctx, tx, policy.StaticIntentArtifactID, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, base)
	}
	if policy.DNSPolicyArtifactID != "" {
		a, err := pgGetPlatformArtifactForUpdate(ctx, tx, policy.DNSPolicyArtifactID, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, a)
	}
	if guard.Phase != "" && parent.Metadata[platformconfig.HostedFleetHandoffMetadata] != "" {
		lkg := platformLKGSnapshotForScope(state.PlatformLKGSnapshots, parent.ArtifactKind, parent.ScopeKey)
		if lkg == nil || lkg.ArtifactID != guard.BaselineArtifactID {
			return ErrConflict
		}
		if err := pgLoadHostedFleetHandoff(ctx, tx, state, lkg.VerifiedByReleaseID, release); err != nil {
			return err
		}
	}
	trace.advance(producerGuardReadMembers)
	ids, ok := parent.Content["artifact_ids"].([]any)
	_, compositionErr := platformconfig.ValidateReleaseComposition(parent)
	if !ok || compositionErr != nil {
		return ErrConflict
	}
	for _, raw := range ids {
		id, ok := raw.(string)
		if !ok || id == parent.ID {
			return ErrConflict
		}
		child, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, child)
		if guard.Phase != "" {
			restore, err := platformconfig.HostedDeclarationRestoreAuthority(child)
			if err != nil {
				return ErrConflict
			}
			if restore != nil {
				history, err := pgGetPlatformArtifactRelease(ctx, tx, restore.History.ReleaseID, false)
				if err != nil {
					return err
				}
				if platformArtifactReleaseIndex(state.PlatformArtifactReleases, history.ID) < 0 {
					state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, history)
				}
			}
			sources, err := retainedTrafficSourceRouteIDs(child)
			if err != nil {
				return err
			}
			for _, id := range sources {
				if platformArtifactIndex(state.PlatformArtifacts, id) >= 0 {
					continue
				}
				source, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
				if err != nil {
					return err
				}
				state.PlatformArtifacts = append(state.PlatformArtifacts, source)
			}
		}
	}
	if policy.InputSource == platformproducer.DNSProducerInputSource {
		trace.advance(producerGuardReadDNSReferences)
		if err := s.pgLoadCellDNSReferences(ctx, tx, parent, state); err != nil {
			return err
		}
		// Dynamic readers can retain historical source activations. A producer
		// has narrower authority: its exact approved activation must be current.
		// pgLoadCellDNSReferences already holds the nonblocking shared source
		// policy lock; load this extra lane without taking a row write lock.
		key := platformsafety.ReleaseLaneKey(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
		lane, err := pgDNSRouteSourceReader(ctx, tx).lane(key)
		if err != nil {
			return err
		}
		state.PlatformReleaseLanes = upsertPlatformReleaseLane(state.PlatformReleaseLanes, lane)
	}
	if businessRouteProjection(policy) && (guard.Phase == model.PlatformArtifactReleaseChannelGray || guard.Phase == model.PlatformArtifactReleaseChannelFull) {
		checked := *guard
		checked.replacedIntentGrayID, err = s.checkRouteIntentPublication(ctx, tx, state, parent, policy, guard)
		if err != nil {
			return err
		}
		guard = &checked
	}
	if err := validateProducerReleaseGuardWithTrace(state, parent, req, principal, s.platformArtifactSigningKeyring(), guard, trace); err != nil {
		return err
	}
	if appVersion {
		return pgCheckAppVersionPublication(ctx, tx, state, parent, guard, policy)
	}
	return nil
}

// The policy release is immutable. Read its scope before taking the scope
// lock; guard validation later requires this exact current lane and authority.
// This preserves policy-before-output lock ordering for every independent cell.
func pgLockProducerPolicy(ctx context.Context, tx *sql.Tx, guard *platformProducerReleaseGuard) error {
	scope, err := pgProducerPolicyScope(ctx, tx, guard)
	if err != nil {
		return err
	}
	return pgLockPromotionScope(ctx, tx, scope, true)
}

func pgProducerPolicyScope(ctx context.Context, tx *sql.Tx, guard *platformProducerReleaseGuard) (string, error) {
	r, err := pgGetPlatformArtifactRelease(ctx, tx, guard.PolicyReleaseID, false)
	if err != nil {
		return "", err
	}
	if r.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || !platformproducer.IsPolicyScope(r.ScopeKey) {
		return "", ErrConflict
	}
	return r.ScopeKey, nil
}
