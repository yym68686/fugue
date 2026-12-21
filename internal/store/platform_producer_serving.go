package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func (s *Store) VerifyProducedTrafficLKG(releaseID, policyReleaseID, baselineArtifactID string, request model.PlatformArtifactVerifyLKGRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	return s.VerifyProducedTrafficLKGContext(context.Background(), releaseID, policyReleaseID, baselineArtifactID, request, principal)
}

func (s *Store) VerifyProducedTrafficLKGContext(ctx context.Context, releaseID, policyReleaseID, baselineArtifactID string, request model.PlatformArtifactVerifyLKGRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	guard, err := producedVerificationIntent(releaseID, policyReleaseID, baselineArtifactID, "verify", request)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.verifyPlatformArtifactReleaseLKG(ctx, releaseID, request, principal, guard)
}

// VerifyProducedTrafficRecoveryLKG verifies a new full publication of the exact
// positive baseline, using new consumer evidence and the current policy fence.
func (s *Store) VerifyProducedTrafficRecoveryLKG(releaseID, policyReleaseID, baselineArtifactID string, request model.PlatformArtifactVerifyLKGRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	return s.VerifyProducedTrafficRecoveryLKGContext(context.Background(), releaseID, policyReleaseID, baselineArtifactID, request, principal)
}

func (s *Store) VerifyProducedTrafficRecoveryLKGContext(ctx context.Context, releaseID, policyReleaseID, baselineArtifactID string, request model.PlatformArtifactVerifyLKGRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	guard, err := producedVerificationIntent(releaseID, policyReleaseID, baselineArtifactID, "verify-recovery", request)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.verifyPlatformArtifactReleaseLKG(ctx, releaseID, request, principal, guard)
}

func (s *Store) RollbackProducedTraffic(id, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID string, req model.PlatformArtifactRollbackRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	return s.RollbackProducedTrafficContext(context.Background(), id, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID, req, principal)
}

func (s *Store) RollbackProducedTrafficContext(ctx context.Context, id, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID string, req model.PlatformArtifactRollbackRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	guard, err := producedRollbackIntent(failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID, req)
	if err != nil {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, err
	}
	return s.rollbackPlatformArtifact(ctx, id, req, principal, guard)
}

// RollbackObsoleteProducedGray is for the internal producer after a live
// withdrawal recheck. The exact inspected candidate, its serving fence and
// the verified full baseline must still agree in the rollback transaction.
// Unlike the usual timeout path, this cannot recover a full publication.
func (s *Store) RollbackObsoleteProducedGray(id, contentHash, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID string, req model.PlatformArtifactRollbackRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	return s.RollbackObsoleteProducedGrayContext(context.Background(), id, contentHash, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID, req, principal)
}

func (s *Store) RollbackObsoleteProducedGrayContext(ctx context.Context, id, contentHash, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID string, req model.PlatformArtifactRollbackRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	guard, err := producedRollbackIntent(failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID, req)
	if err != nil || !platformproducer.ValidDigest(contentHash) {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrInvalidInput
	}
	guard.ObsoleteGrayHash = contentHash
	return s.rollbackPlatformArtifact(ctx, id, req, principal, guard)
}

// RollbackReboundProducedTrafficContext requires a fresh, locked origin
// check in the rollback transaction, including for unverified full releases.
func (s *Store) RollbackReboundProducedTrafficContext(ctx context.Context, candidate model.PlatformArtifact, failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID string, req model.PlatformArtifactRollbackRequest, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	guard, err := producedRollbackIntent(failedReleaseID, policyReleaseID, previousFullReleaseID, baselineArtifactID, req)
	if err != nil || !platformproducer.ValidDigest(candidate.ContentHash) {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, model.PlatformReleaseMessage{}, nil, ErrInvalidInput
	}
	guard.ReboundOriginHash = candidate.ContentHash
	return s.rollbackPlatformArtifact(ctx, candidate.ID, req, principal, guard)
}

func producerActivePublication(state *storeProjection, scope, channel string) (model.PlatformArtifactRelease, bool) {
	lane, ok := platformReleaseLaneByKey(state.PlatformReleaseLanes, platformsafety.ReleaseLaneKey(model.PlatformArtifactKindReleaseSet, scope, channel))
	if !ok || lane.Frozen || lane.ActiveReleaseID == "" {
		return model.PlatformArtifactRelease{}, false
	}
	index := platformArtifactReleaseIndex(state.PlatformArtifactReleases, lane.ActiveReleaseID)
	if index < 0 {
		return model.PlatformArtifactRelease{}, false
	}
	r := state.PlatformArtifactReleases[index]
	return r, r.Status == model.PlatformArtifactReleaseStatusActive && r.LaneKey == lane.LaneKey && r.FencingToken == lane.FencingToken && r.FencingToken > 0
}

func producerOwnsPublication(r model.PlatformArtifactRelease) bool {
	return r.ReleasedByType == model.ActorTypeBootstrap && r.ReleasedByID == platformproducer.Actor
}

// CanReplaceTimedOutGray identifies a stalled, continuously managed route
// rollout. The producer first tries ordinary rollback. The transaction repeats
// this test under the lane locks before accepting a different signed shadow.
func CanReplaceTimedOutGray(policy platformproducer.Policy, authority string, full, gray model.PlatformArtifactRelease, old model.PlatformArtifact, lkg *model.PlatformLKGSnapshot, now time.Time) bool {
	return policy.PublicationRole == platformconfig.PublicationRoleCellRoutes &&
		replaceableProducerGray(policy, authority, full, gray, old, lkg, now) &&
		!now.Before(gray.ReleasedAt.Add(time.Duration(policy.Serving.RolloutTimeoutSeconds)*time.Second))
}

func replaceableProducerGray(policy platformproducer.Policy, authority string, full, gray model.PlatformArtifactRelease, old model.PlatformArtifact, lkg *model.PlatformLKGSnapshot, now time.Time) bool {
	if policy.Mode != "serving" || policy.Serving == nil || policy.Serving.SinglePublication {
		return false
	}
	if lkg == nil || !lkg.ExpiresAt.After(now) || full.ID != lkg.VerifiedByReleaseID || full.ArtifactID != lkg.ArtifactID || full.VerificationState != model.PlatformArtifactVerificationStateVerified {
		return false
	}
	if !producerOwnsPublication(gray) || gray.ReleaseChannel != model.PlatformArtifactReleaseChannelGray || gray.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
		gray.PinnedRollbackGeneration != lkg.Generation || gray.CanaryRuleRef != policy.Serving.CanaryRuleRef || !gray.ReleasedAt.After(full.ReleasedAt) {
		return false
	}
	return old.ID == gray.ArtifactID && old.ID != full.ArtifactID && old.ScopeKey == policy.TargetScope &&
		old.Metadata[platformproducer.PolicyReleaseMetadata] == authority && platformproducer.ValidDigest(old.Metadata[platformproducer.SourceDigestMetadata])
}

func validateProducerServingPhase(state *storeProjection, parent model.PlatformArtifact, req model.PlatformArtifactReleaseRequest, policy platformproducer.Policy, keys bundleauth.Keyring, guard *platformProducerReleaseGuard) error {
	fail := func(reason string) error {
		return fmt.Errorf("%w: automatic traffic publication: %s", ErrConflict, reason)
	}
	if policy.Mode != "serving" || policy.Serving == nil || guard.BaselineArtifactID == "" {
		return fail("serving authority unavailable")
	}
	now := time.Now().UTC()
	lkg := verifiedPlatformLKGSnapshotFromState(state, parent.ArtifactKind, parent.ScopeKey, now, keys)
	if lkg == nil || lkg.ArtifactID != guard.BaselineArtifactID {
		return fail("verified baseline changed or missing")
	}
	i := platformArtifactReleaseIndex(state.PlatformArtifactReleases, lkg.VerifiedByReleaseID)
	if i < 0 {
		return fail("baseline verification release missing")
	}
	baseline := state.PlatformArtifactReleases[i]
	if baseline.ArtifactID != lkg.ArtifactID || baseline.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || baseline.VerificationState != model.PlatformArtifactVerificationStateVerified || baseline.VerifiedLKGGeneration != lkg.Generation {
		return fail("initial full verified baseline required")
	}
	if !producerRecoveryPhase(guard) {
		if raw, marked := parent.Metadata[platformproducer.OfflinePredecessorMetadata]; marked &&
			!offlineProducerPredecessorMatches(raw, parent.ScopeKey, *lkg, baseline) {
			return fail("offline membership predecessor changed")
		}
		if err := validateRetainedTrafficBaseline(state, parent, baseline, *lkg, now, keys); err != nil {
			return err
		}
	}
	full, ok := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelFull)
	if !ok || full.ID != guard.PreviousFullReleaseID {
		return fail("full authority changed")
	}
	gray, hasGray := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelGray)
	shadow, hasShadow := producerActivePublication(state, parent.ScopeKey, model.PlatformArtifactReleaseChannelShadow)
	owned := func(r model.PlatformArtifactRelease) bool {
		return producerOwnsPublication(r) && r.ArtifactID == parent.ID && r.Generation == parent.Generation && r.VerificationState != model.PlatformArtifactVerificationStateFailed
	}
	settings := policy.Serving
	switch guard.Phase {
	case model.PlatformArtifactReleaseChannelGray:
		if settings.SinglePublication && hasVerifiedProducerPublication(state, parent.ScopeKey, guard.PolicyReleaseID) {
			return fail("single publication already verified")
		}
		if req.ReleaseChannel != model.PlatformArtifactReleaseChannelGray || req.CanaryRuleRef != settings.CanaryRuleRef || full.ArtifactID != lkg.ArtifactID || !hasShadow || !owned(shadow) {
			return fail("gray must extend the verified full baseline with its current produced shadow")
		}
		if hasGray && gray.ReleasedAt.After(full.ReleasedAt) && gray.VerificationState != model.PlatformArtifactVerificationStateFailed && gray.ArtifactID != parent.ID {
			// Never reissue a superseded source. The standard publication path
			// still verifies the exact predecessor, monotonic sequence, input
			// proof, capability observations and publication fence atomically.
			i := platformArtifactIndex(state.PlatformArtifacts, gray.ArtifactID)
			if i < 0 || gray.ID != guard.PreviousReleaseID || !shadow.ReleasedAt.After(gray.ReleasedAt) {
				return fail("another gray publication is still active")
			}
			old := state.PlatformArtifacts[i]
			replicaChanged := guard.replacedReplicaGrayID != "" && guard.replacedReplicaGrayID == gray.ID
			timedOut := CanReplaceTimedOutGray(policy, guard.PolicyReleaseID, full, gray, old, lkg, now)
			if (!replicaChanged && !timedOut) ||
				!platformsafety.EvaluateArtifactIntegrity(old, keys).Pass || old.Status != model.PlatformArtifactStatusValidated ||
				old.Metadata[platformproducer.SourceDigestMetadata] == parent.Metadata[platformproducer.SourceDigestMetadata] ||
				!now.Before(shadow.ReleasedAt.Add(time.Duration(settings.RolloutTimeoutSeconds)*time.Second)) {
				return fail("another gray publication is still active")
			}
		}
		if _, err := platformconfig.ResolveTrafficCanary(parent, settings.CanaryRuleRef); err != nil {
			return fail("declared cohort unavailable")
		}
	case model.PlatformArtifactReleaseChannelFull:
		if hasGray && !now.Before(gray.ReleasedAt.Add(time.Duration(settings.RolloutTimeoutSeconds)*time.Second)) {
			return fail("gray publication timed out")
		}
		if req.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || req.CanaryRuleRef != "" || !hasGray || !owned(gray) || !hasShadow || !owned(shadow) || gray.CanaryRuleRef != settings.CanaryRuleRef || !gray.ReleasedAt.After(full.ReleasedAt) || gray.PinnedRollbackGeneration != lkg.Generation || now.Before(gray.ReleasedAt.Add(time.Duration(settings.GrayMinSeconds)*time.Second)) {
			return fail("current gray publication and minimum age required")
		}
	case "verify":
		if !now.Before(full.ReleasedAt.Add(time.Duration(settings.RolloutTimeoutSeconds) * time.Second)) {
			return fail("full publication timed out")
		}
		if req.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || !owned(full) || full.PinnedRollbackGeneration != lkg.Generation || now.Before(full.ReleasedAt.Add(time.Duration(settings.FullMinSeconds)*time.Second)) {
			return fail("current full publication and minimum age required")
		}
	case "verify-recovery":
		if req.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || !owned(full) ||
			parent.ID != lkg.ArtifactID || full.PinnedRollbackGeneration != lkg.Generation ||
			full.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
			(hasGray && gray.ReleasedAt.After(full.ReleasedAt) && gray.VerificationState != model.PlatformArtifactVerificationStateFailed) ||
			now.Before(full.ReleasedAt.Add(time.Duration(settings.FullMinSeconds)*time.Second)) {
			return fail("recovery must verify the current exact positive baseline with no newer serving candidate")
		}
		// Recovery can outlast a rollout timeout while its predecessor is
		// repaired. Actual current-fence consumer proofs remain mandatory.
	case "rollback":
		i := platformArtifactReleaseIndex(state.PlatformArtifactReleases, guard.FailedReleaseID)
		if i < 0 {
			return fail("failed publication missing")
		}
		failed := state.PlatformArtifactReleases[i]
		latest := full
		if hasGray && gray.ReleasedAt.After(full.ReleasedAt) {
			latest = gray
		}
		if parent.ID == lkg.ArtifactID || failed.VerificationState == model.PlatformArtifactVerificationStateVerified || failed.ID != latest.ID || !owned(failed) || failed.PinnedRollbackGeneration != lkg.Generation || req.ReleaseChannel != failed.ReleaseChannel {
			return fail("only the current serving candidate may recover")
		}
		switch {
		case guard.ReboundOriginHash != "":
			if failed.VerificationState != model.PlatformArtifactVerificationStateServingUnverified ||
				parent.ContentHash != guard.ReboundOriginHash || !platformsafety.EvaluateArtifactIntegrity(parent, keys).Pass ||
				parent.Metadata[platformproducer.PolicyReleaseMetadata] != guard.PolicyReleaseID ||
				(failed.ReleaseChannel == model.PlatformArtifactReleaseChannelGray && full.ArtifactID != lkg.ArtifactID) {
				return fail("rebound origin must match the inspected serving candidate and policy")
			}
		case guard.ObsoleteGrayHash != "":
			if failed.ReleaseChannel != model.PlatformArtifactReleaseChannelGray || full.ArtifactID != lkg.ArtifactID || parent.ContentHash != guard.ObsoleteGrayHash || !platformsafety.EvaluateArtifactIntegrity(parent, keys).Pass {
				return fail("obsolete withdrawal must match the inspected gray candidate and verified full baseline")
			}
		case parent.Metadata[platformproducer.PolicyReleaseMetadata] == guard.PolicyReleaseID && now.Before(failed.ReleasedAt.Add(time.Duration(settings.RolloutTimeoutSeconds)*time.Second)):
			return fail("only a timed-out or obsolete current serving candidate may recover under the same policy")
		}
	default:
		return fail("unknown automatic action")
	}
	return nil
}

func offlineProducerPredecessorMatches(raw, scope string, lkg model.PlatformLKGSnapshot, baseline model.PlatformArtifactRelease) bool {
	var pin model.PlatformPublicationPrecondition
	return scope == platformconfig.GlobalScopeKey && len(raw) <= 1024 && json.Unmarshal([]byte(raw), &pin) == nil &&
		pin.ArtifactID == lkg.ArtifactID && pin.ContentHash == lkg.ContentHash && pin.ReleaseID == lkg.VerifiedByReleaseID &&
		pin.ReleaseID == baseline.ID && pin.FencingToken > 0 && pin.FencingToken == baseline.FencingToken
}
