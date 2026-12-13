package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func cellLifecycle(operation string) bool {
	return operation == "pause_cell" || operation == "resume_cell"
}

// Pin mutable release evidence too. A verification or failure can change the
// meaning of the same release ID without advancing its lane fence.
func cellPublicationPin(a model.PlatformArtifact, r model.PlatformArtifactRelease) map[string]any {
	return map[string]any{"artifact_id": a.ID, "content_hash": a.ContentHash, "release_id": r.ID,
		"fencing_token": r.FencingToken, "version": r.Version, "verification_state": r.VerificationState}
}

func cellTrafficDigest(state *storeProjection, full model.PlatformArtifact, release model.PlatformArtifactRelease, keys bundleauth.Keyring) (string, error) {
	if release.Version <= 0 || release.ReleasedAt.IsZero() {
		return "", ErrConflict
	}
	pins := map[string]any{"full": cellPublicationPin(full, release), "gray": nil}
	key := platformsafety.ReleaseLaneKey(full.ArtifactKind, full.ScopeKey, "gray")
	if lane, ok := platformReleaseLaneByKey(state.PlatformReleaseLanes, key); ok {
		if lane.Frozen {
			return "", ErrConflict
		}
		if lane.ActiveReleaseID != "" {
			gray, found := producerActivePublication(state, full.ScopeKey, "gray")
			i := platformArtifactIndex(state.PlatformArtifacts, gray.ArtifactID)
			if !found || i < 0 || gray.Version <= 0 || gray.ReleasedAt.IsZero() {
				return "", ErrConflict
			}
			candidate := state.PlatformArtifacts[i]
			pin := model.PlatformPublicationPrecondition{ArtifactID: gray.ArtifactID, ContentHash: candidate.ContentHash, ReleaseID: gray.ID, FencingToken: gray.FencingToken}
			if _, _, err := exactPublication(state, pin, full.ArtifactKind, full.ScopeKey, "gray", keys, true); err != nil {
				return "", err
			}
			if candidate.Content["publication_role"] != full.Content["publication_role"] || (!gray.ReleasedAt.Before(release.ReleasedAt) && gray.VerificationState != model.PlatformArtifactVerificationStateFailed) {
				return "", fmt.Errorf("%w: unresolved Cell gray publication", ErrConflict)
			}
			pins["gray"] = cellPublicationPin(candidate, gray)
		}
	}
	return platformconfig.Digest(pins)
}

// Absence of a successful probe is not absence of a consumer. Include failed,
// old-generation and shadow observations and honor the longest declared lease.
func cellConsumersQuiet(state *storeProjection, scope string, now time.Time) bool {
	window := 90 * time.Second
	for _, set := range state.ExpectedConsumerSets {
		if set.ScopeKey != scope {
			continue
		}
		for _, expected := range set.Consumers {
			ttl := time.Duration(expected.HeartbeatFreshnessSeconds) * time.Second
			if ttl <= 0 || int(ttl/time.Second) != expected.HeartbeatFreshnessSeconds {
				return false
			}
			window = max(window, ttl)
		}
	}
	for _, facts := range [][]model.PlatformConsumerInstance{state.PlatformConsumerInstances, state.PlatformShadowConsumers} {
		for _, fact := range facts {
			if fact.ScopeKey == scope && (fact.LastHeartbeatAt.IsZero() || !fact.LastHeartbeatAt.Add(window).Before(now)) {
				return false
			}
		}
	}
	return true
}

func validateCellLifecycle(state *storeProjection, p platformproducer.Policy, r *model.PlatformProducerReconfiguration, full model.PlatformArtifact, release model.PlatformArtifactRelease, keys bundleauth.Keyring, now time.Time) error {
	if !producerOwnsPublication(release) || full.Content["publication_role"] != p.PublicationRole || release.VerificationState != model.PlatformArtifactVerificationStateVerified || release.VerifiedLKGGeneration != full.Generation {
		return ErrConflict
	}
	if _, err := platformconfig.ValidateReleaseComposition(full); err != nil {
		return ErrConflict
	}
	if _, err := platformconfig.ResolveTrafficCanary(full, p.Serving.CanaryRuleRef); err != nil {
		return ErrConflict
	}
	digest, err := cellTrafficDigest(state, full, release, keys)
	if err != nil {
		return err
	}
	if digest != r.VerificationEvidenceHash {
		return fmt.Errorf("%w: Cell traffic evidence changed", ErrConflict)
	}
	if r.Operation == "pause_cell" {
		if full.Metadata[platformproducer.PolicyReleaseMetadata] != r.PreviousPolicy.ReleaseID || !cellConsumersQuiet(state, p.TargetScope, now) {
			return fmt.Errorf("%w: Cell still active or full belongs to another producer", ErrConflict)
		}
		return nil
	}
	lkg := verifiedPlatformLKGSnapshotFromState(state, full.ArtifactKind, p.TargetScope, now, keys)
	if lkg == nil || lkg.ArtifactID != full.ID || lkg.ContentHash != full.ContentHash || lkg.VerifiedByReleaseID != release.ID {
		return fmt.Errorf("%w: no current positive Cell baseline", ErrConflict)
	}
	if p.DNSSource != nil {
		if err := validateDNSProducerPolicySelection(stateDNSRouteSourceReader(state), p.DNSSource.ProducerPolicy, keys); err != nil {
			return err
		}
	} else {
		if err := validateProducerStaticSources(state, full, p, keys); err != nil {
			return fmt.Errorf("%w: invalid Cell static sources", err)
		}
	}
	return validateFullReleaseSetInState(state, full, keys, now)
}

// Called under both producer and target promotion locks. Pausing never tries
// to repair a superseded upstream or turn historical evidence into an LKG.
func (s *Store) pgLoadCellLifecycle(ctx context.Context, tx *sql.Tx, state *storeProjection, p platformproducer.Policy, r *model.PlatformProducerReconfiguration) error {
	idx := platformArtifactIndex(state.PlatformArtifacts, r.ServingFull.ArtifactID)
	if idx < 0 {
		return ErrConflict
	}
	full := state.PlatformArtifacts[idx]
	if full.ArtifactKind != model.PlatformArtifactKindReleaseSet || full.ScopeKey != p.TargetScope {
		return ErrConflict
	}
	// The reconfiguration transaction has already locked both traffic lanes
	// and their publications. Load the immutable members only on resume.
	if r.Operation == "resume_cell" {
		if err := pgLoadReleaseSetMembers(ctx, tx, full, state); err != nil {
			return err
		}
	}
	if _, err := pgLoadReleaseSetConsumers(ctx, tx, full, state); err != nil {
		return err
	}
	if r.Operation == "resume_cell" {
		if err := s.pgLoadCellDNSReferences(ctx, tx, full, state); err != nil {
			return err
		}
		if p.DNSSource != nil {
			if err := pgLoadDNSProducerSelection(ctx, tx, state, p); err != nil {
				return err
			}
		} else if err := pgLoadProducerMembershipInputs(ctx, tx, state, p, p); err != nil {
			return err
		}
	}
	if gray, ok := producerActivePublication(state, p.TargetScope, "gray"); ok && platformArtifactIndex(state.PlatformArtifacts, gray.ArtifactID) < 0 {
		a, err := pgGetPlatformArtifactForUpdate(ctx, tx, gray.ArtifactID, true)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, a)
	}
	return nil
}
