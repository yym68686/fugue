package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func pgLoadHostedFleetHandoff(ctx context.Context, tx *sql.Tx, state *storeProjection, baselineReleaseID string, active model.PlatformArtifactRelease) error {
	// The last known good release is superseded between full activation
	// and verification. Resolve its exact release ID even in that interval.
	full, err := stateDNSRouteSourceReader(state).release(baselineReleaseID)
	if err != nil {
		return err
	}
	i := platformArtifactIndex(state.PlatformArtifacts, full.ArtifactID)
	if i < 0 {
		return ErrConflict
	}
	prior := state.PlatformArtifacts[i]
	previous, err := pgGetPlatformArtifactRelease(ctx, tx, prior.Metadata[platformproducer.PolicyReleaseMetadata], false)
	if err != nil {
		return err
	}
	state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, previous)
	ids := []string{previous.ArtifactID, prior.Metadata[platformproducer.DNSPolicyIDMetadata]}
	removal := active
	if active.FencingToken == previous.FencingToken+2 {
		pending, err := pgReleaseAtFence(ctx, tx, previous.LaneKey, previous.FencingToken+1)
		if err != nil {
			return err
		}
		policy, err := pgGetPlatformArtifactForUpdate(ctx, tx, pending.ArtifactID, true)
		if err != nil {
			return err
		}
		removed, err := platformproducer.Decode(policy)
		if err != nil {
			return ErrConflict
		}
		state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, pending)
		state.PlatformArtifacts = append(state.PlatformArtifacts, policy)
		ids = append(ids, removed.DNSPolicyArtifactID)
		removal = pending
	}
	if full.ReleasedAt.After(removal.ReleasedAt) {
		h, err := pgMaintenanceRollback(ctx, tx, removal, full)
		if err != nil {
			return err
		}
		state.maintenanceRollback = &h
	}
	for _, id := range ids {
		old, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, old)
	}
	return nil
}

// The activation's existing canonical idempotency key binds the operation,
// predecessor policy, exact serving full, and verification evidence hash.
// Reconstruct it instead of treating any two signed policies as a handoff.
// Both callers verify the active producer and positive LKG in their own read.
func validateHostedFleetHandoff(read dnsRouteSourceReader, activeID string, prior model.PlatformArtifact, full model.PlatformArtifactRelease, lkg model.PlatformLKGSnapshot, keys bundleauth.Keyring, candidate *model.PlatformArtifact) error {
	ref, _, err := platformconfig.HostedAddressAuthority(prior)
	if err != nil || ref == nil || !producerOwnsPublication(full) || prior.ScopeKey != platformconfig.GlobalScopeKey ||
		full.ArtifactID != prior.ID || lkg.ArtifactID != prior.ID || lkg.ContentHash != prior.ContentHash || lkg.VerifiedByReleaseID != full.ID {
		return ErrConflict
	}
	active, err := read.release(activeID)
	if err != nil || !strings.HasPrefix(active.IdempotencyKey, "producer-reconfiguration/sha256:") {
		return ErrConflict
	}
	previous, err := read.release(prior.Metadata[platformproducer.PolicyReleaseMetadata])
	if err == nil && active.FencingToken == previous.FencingToken+2 && read.releaseAtFence != nil {
		pending, err := read.releaseAtFence(previous.LaneKey, previous.FencingToken+1)
		if err != nil || pending.Status != model.PlatformArtifactReleaseStatusSuperseded ||
			active.LaneKey != pending.LaneKey || active.Status != model.PlatformArtifactReleaseStatusActive || active.ReleasedAt.Before(pending.ReleasedAt) {
			return ErrConflict
		}
		restored, err := read.artifact(active.ArtifactID)
		if err != nil || restored.Generation != active.Generation || restored.ID != active.ArtifactID {
			return ErrConflict
		}
		return validateMaintenanceRecovery(read, prior, full, pending, restored, lkg.VerificationEvidenceHash, active.IdempotencyKey, keys, candidate)
	}
	if err != nil || previous.ID == active.ID || active.FencingToken != previous.FencingToken+1 || previous.FencingToken <= 0 ||
		previous.Status != model.PlatformArtifactReleaseStatusSuperseded || previous.LaneKey != active.LaneKey ||
		previous.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || previous.ScopeKey != platformproducer.Scope ||
		previous.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow || full.ReleasedAt.After(active.ReleasedAt) {
		return ErrConflict
	}
	old, err := read.artifact(previous.ArtifactID)
	if err != nil || old.ScopeKey != platformproducer.Scope || old.ArtifactKind != model.PlatformArtifactKindPolicySnapshot ||
		old.Generation != previous.Generation || old.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(old, keys).Pass {
		return ErrConflict
	}
	next, err := read.artifact(active.ArtifactID)
	if err != nil {
		return ErrConflict
	}
	b, err := platformproducer.Decode(old)
	if err != nil || b.InputSource != "business-static-intent" || !hostedPolicyBindingsMatch(prior, b, previous.ID) {
		return ErrConflict
	}
	a, err := platformproducer.Decode(next)
	if err != nil {
		return ErrConflict
	}
	precondition := model.PlatformProducerReconfiguration{PreviousPolicy: publicationPin(old, previous), ServingFull: publicationPin(prior, full), VerificationEvidenceHash: lkg.VerificationEvidenceHash}
	operation, err := hostedFleetHandoffOperation(next, precondition, active.IdempotencyKey)
	if err != nil {
		return ErrConflict
	}
	inputs := &storeProjection{}
	for _, id := range []string{b.StaticIntentArtifactID, b.DNSPolicyArtifactID, a.DNSPolicyArtifactID} {
		input, err := read.artifact(id)
		if err != nil {
			return ErrConflict
		}
		inputs.PlatformArtifacts = append(inputs.PlatformArtifacts, input)
	}
	switch operation {
	case "dns_availability":
		return validateProducerDNSInputChange(inputs, b, a, keys, platformproducer.ValidateDNSAvailabilityUpdate)
	case "dynamic_quality":
		return validateProducerDNSInputChange(inputs, b, a, keys, platformproducer.ValidateHostedQualityUpdate)
	}
	return validateProducerDNSInputChange(inputs, b, a, keys, func(previous, next platformproducer.Policy, static, oldDNS, newDNS model.PlatformArtifact) error {
		held, err := platformproducer.ValidateHostedOfflineHandoff(previous, next, static, oldDNS, newDNS, prior, nil)
		if err != nil {
			return err
		}
		if err = requireHostedHandoffDNSExclusion(read, prior, held, keys); err != nil {
			return err
		}
		if candidate != nil {
			held, err = platformproducer.ValidateHostedOfflineHandoff(previous, next, static, oldDNS, newDNS, prior, candidate)
			if err != nil {
				return err
			}
			return requireHostedHandoffDNSExclusion(read, *candidate, held, keys)
		}
		return nil
	})
}

func requireHostedHandoffDNSExclusion(read dnsRouteSourceReader, parent model.PlatformArtifact, held []platformproducer.OfflineEdge, keys bundleauth.Keyring) error {
	_, err := platformconfig.ValidateReleaseComposition(parent)
	if err != nil {
		return err
	}
	ids, idsOK := parent.Content["artifact_ids"].([]any)
	kinds, kindsOK := parent.Content["artifact_kinds"].([]any)
	if !idsOK || !kindsOK || len(ids) != len(kinds) {
		return ErrConflict
	}
	for i, id := range ids {
		if kinds[i] != model.PlatformArtifactKindDNSAnswerBundle {
			continue
		}
		id, ok := id.(string)
		if !ok {
			return ErrConflict
		}
		a, err := read.artifact(id)
		if err != nil || a.ID != id || a.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle || a.ScopeKey != parent.ScopeKey ||
			a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass {
			return ErrConflict
		}
		if check := safeRolloutDNSOfflineExclusionCheck(a, held); check != "" {
			return fmt.Errorf("%w: hosted policy handoff lacks signed DNS exclusion: %s", ErrConflict, check)
		}
		return nil
	}
	return ErrConflict
}

func hostedFleetHandoffOperation(next model.PlatformArtifact, precondition model.PlatformProducerReconfiguration, key string) (string, error) {
	for _, operation := range []string{"dynamic_quality", "edge_offline", "dns_availability"} {
		precondition.Operation = operation
		expected, err := producerReconfigurationKey(next, precondition)
		if err == nil && key == expected {
			return operation, nil
		}
	}
	return "", fmt.Errorf("%w: hosted custody handoff lacks a supported activation bound to this full release and its positive LKG", ErrConflict)
}

func hostedPolicyBindingsMatch(a model.PlatformArtifact, p platformproducer.Policy, policyRelease string) bool {
	return policyRelease != "" && a.Metadata[platformproducer.PolicyReleaseMetadata] == policyRelease &&
		p.DNSPolicyArtifactID != "" && a.Metadata[platformproducer.DNSPolicyIDMetadata] == p.DNSPolicyArtifactID &&
		p.DNSPolicyDigest != "" && a.Metadata[platformproducer.DNSPolicyDigestMetadata] == p.DNSPolicyDigest &&
		p.StaticIntentArtifactID != "" && a.Metadata[platformproducer.StaticIntentIDMetadata] == p.StaticIntentArtifactID &&
		p.StaticIntentDigest != "" && a.Metadata[platformproducer.StaticIntentDigestMetadata] == p.StaticIntentDigest
}
