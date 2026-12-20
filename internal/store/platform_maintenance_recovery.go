package store

import (
	"context"
	"database/sql"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

const maintenanceRecovery = "edge_maintenance_recovery"

func publicationPin(a model.PlatformArtifact, r model.PlatformArtifactRelease) model.PlatformPublicationPrecondition {
	return model.PlatformPublicationPrecondition{ArtifactID: a.ID, ContentHash: a.ContentHash, ReleaseID: r.ID, FencingToken: r.FencingToken}
}

// Only one intervening fence is admissible. Never search older policies for
// one that happens to match the requested change.
func pgReleaseAtFence(ctx context.Context, tx *sql.Tx, lane string, fence int64) (model.PlatformArtifactRelease, error) {
	var id string
	err := tx.QueryRowContext(ctx, `SELECT min(id) FROM fugue_platform_artifact_releases WHERE lane_key=$1 AND fencing_token=$2 HAVING count(*)=1`, lane, fence).Scan(&id)
	if err != nil {
		return model.PlatformArtifactRelease{}, mapDBErr(err)
	}
	return pgGetPlatformArtifactRelease(ctx, tx, id, false)
}

// Keep the caller pinned to the live verified full. Only the removal key
// uses historical evidence. A rollback receives a new fence and a new LKG
// verification, even when it restores the byte-identical artifact.
type maintenanceRollback struct {
	original, gray model.PlatformArtifactRelease
	message        model.PlatformReleaseMessage
	attempt        model.PlatformArtifact
}

func pgMaintenanceRollback(ctx context.Context, tx *sql.Tx, pending, full model.PlatformArtifactRelease) (maintenanceRollback, error) {
	var h maintenanceRollback
	var err error
	h.original, err = pgReleaseAtFence(ctx, tx, full.LaneKey, full.FencingToken-1)
	if err != nil {
		return h, err
	}
	// The failed gray can already have been superseded by the restore's
	// own gray when the full promotion rechecks the hosted reservation.
	var id string
	err = tx.QueryRowContext(ctx, `SELECT min(id) FROM fugue_platform_artifact_releases
		WHERE artifact_kind=$1 AND scope_key=$2 AND release_channel='gray'
		AND status IN ('active','superseded') AND released_at > $3 AND released_at < $4
		HAVING count(*)=1`, full.ArtifactKind, full.ScopeKey, pending.ReleasedAt, full.ReleasedAt).Scan(&id)
	if err != nil {
		return h, mapDBErr(err)
	}
	h.gray, err = pgGetPlatformArtifactRelease(ctx, tx, id, false)
	if err != nil {
		return h, err
	}
	h.attempt, err = pgGetPlatformArtifactForUpdate(ctx, tx, h.gray.ArtifactID, false)
	if err != nil {
		return h, err
	}
	h.message, err = scanPlatformReleaseMessage(tx.QueryRowContext(ctx, `SELECT id,release_id,artifact_id,artifact_kind,scope_key,scope_json,generation,release_channel,message_type,created_at,expires_at,ack_count
		FROM fugue_platform_release_messages WHERE id=(SELECT min(id) FROM fugue_platform_release_messages WHERE release_id=$1 AND message_type=$2 HAVING count(*)=1)`,
		full.ID, model.PlatformReleaseMessageTypeRollback))
	return h, err
}

func verifiedMaintenanceFull(r model.PlatformArtifactRelease, prior model.PlatformArtifact) bool {
	if r.ID == "" || r.ArtifactID != prior.ID || r.ArtifactKind != prior.ArtifactKind || r.ScopeKey != prior.ScopeKey || r.Generation != prior.Generation {
		return false
	}
	if r.ReleaseChannel != "full" || r.LaneKey != platformsafety.ReleaseLaneKey(prior.ArtifactKind, prior.ScopeKey, "full") || r.FencingToken <= 0 ||
		!producerOwnsPublication(r) || r.OverrideMode != "" || len(r.BypassedInvariants) != 0 {
		return false
	}
	return r.VerificationState == model.PlatformArtifactVerificationStateVerified && r.VerifiedLKGGeneration == prior.Generation &&
		r.VerifiedAt != nil && !r.VerifiedAt.Before(r.ReleasedAt) && len(r.VerificationEvidence) > 0
}

func (h maintenanceRollback) matchesFailedGray(pending, full model.PlatformArtifactRelease, keys bundleauth.Keyring) bool {
	g := h.gray
	if g.Status != model.PlatformArtifactReleaseStatusActive && g.Status != model.PlatformArtifactReleaseStatusSuperseded {
		return false
	}
	if g.ID == "" || g.FencingToken <= 0 || g.ReleaseChannel != "gray" || g.LaneKey != platformsafety.ReleaseLaneKey(full.ArtifactKind, full.ScopeKey, "gray") ||
		g.ArtifactKind != full.ArtifactKind || g.ScopeKey != full.ScopeKey || g.ArtifactID == "" || g.ArtifactID == full.ArtifactID {
		return false
	}
	if !producerOwnsPublication(g) || g.OverrideMode != "" || len(g.BypassedInvariants) != 0 ||
		!g.ReleasedAt.After(pending.ReleasedAt) || !g.ReleasedAt.Before(full.ReleasedAt) {
		return false
	}
	if g.VerificationState != model.PlatformArtifactVerificationStateFailed || g.VerificationEvidence["producer_policy_release_id"] != pending.ID ||
		g.VerificationEvidence["recovered_by_release_id"] != full.ID || g.VerificationEvidence["failed_source_digest"] == "" {
		return false
	}
	a := h.attempt
	return a.ID == g.ArtifactID && a.Generation == g.Generation && a.ArtifactKind == g.ArtifactKind && a.ScopeKey == g.ScopeKey &&
		a.Status == model.PlatformArtifactStatusValidated && platformsafety.EvaluateArtifactIntegrity(a, keys).Pass &&
		a.Metadata[platformproducer.PolicyReleaseMetadata] == pending.ID &&
		a.Metadata[platformproducer.SourceDigestMetadata] == g.VerificationEvidence["failed_source_digest"]
}

func maintenanceRemovalPin(read dnsRouteSourceReader, prior model.PlatformArtifact, base, pending, full model.PlatformArtifactRelease, evidence string, keys bundleauth.Keyring) (model.PlatformPublicationPrecondition, string, error) {
	if !full.ReleasedAt.After(pending.ReleasedAt) {
		return publicationPin(prior, full), evidence, nil
	}
	reject := model.PlatformPublicationPrecondition{}
	if read.maintenanceRollback == nil || !verifiedMaintenanceFull(full, prior) ||
		full.RollbackTargetGeneration != prior.Generation || full.PinnedRollbackGeneration != prior.Generation {
		return reject, "", ErrConflict
	}
	current, err := platformconfig.Digest(full.VerificationEvidence)
	if err != nil || current != evidence {
		return reject, "", ErrConflict
	}
	h, err := read.maintenanceRollback(pending, full)
	if err != nil || !h.matchesFailedGray(pending, full, keys) {
		return reject, "", ErrConflict
	}
	m := h.message
	if m.ID == "" || m.MessageType != model.PlatformReleaseMessageTypeRollback || m.ReleaseID != full.ID || m.ArtifactID != prior.ID ||
		m.ArtifactKind != prior.ArtifactKind || m.ScopeKey != prior.ScopeKey || m.Scope != prior.Scope || m.Generation != prior.Generation ||
		m.ReleaseChannel != "full" || !m.CreatedAt.Equal(full.ReleasedAt) {
		return reject, "", ErrConflict
	}
	r := h.original
	if !verifiedMaintenanceFull(r, prior) || r.ID == full.ID || r.Status != model.PlatformArtifactReleaseStatusSuperseded ||
		r.FencingToken != full.FencingToken-1 || r.ReleasedAt.Before(base.ReleasedAt) || r.VerifiedAt.After(pending.ReleasedAt) {
		return reject, "", ErrConflict
	}
	digest, err := platformconfig.Digest(r.VerificationEvidence)
	return publicationPin(prior, r), digest, err
}

// Reconstruct both activation keys against their own release and LKG.
// A failed gray does not authorize inheriting another producer's full.
func validateMaintenanceRecovery(read dnsRouteSourceReader, prior model.PlatformArtifact, full model.PlatformArtifactRelease, pending model.PlatformArtifactRelease, restored model.PlatformArtifact, evidence, restoreKey string, keys bundleauth.Keyring, candidate *model.PlatformArtifact) error {
	base, err := read.release(prior.Metadata[platformproducer.PolicyReleaseMetadata])
	if err != nil || base.ID != prior.Metadata[platformproducer.PolicyReleaseMetadata] || base.Status != model.PlatformArtifactReleaseStatusSuperseded ||
		base.LaneKey != platformsafety.ReleaseLaneKey(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow") ||
		base.LaneKey != pending.LaneKey || base.FencingToken <= 0 || pending.FencingToken != base.FencingToken+1 ||
		!producerOwnsPublication(full) || full.ArtifactID != prior.ID || full.ReleasedAt.Before(base.ReleasedAt) {
		return ErrConflict
	}
	policy := func(r model.PlatformArtifactRelease) (model.PlatformArtifact, error) {
		a, e := read.artifact(r.ArtifactID)
		if e != nil || r.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || r.ScopeKey != platformproducer.Scope || r.ReleaseChannel != "shadow" ||
			a.ID != r.ArtifactID || a.ArtifactKind != r.ArtifactKind || a.Generation != r.Generation || a.ScopeKey != r.ScopeKey || a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass {
			return a, ErrConflict
		}
		return a, nil
	}
	first, err := policy(base)
	if err != nil {
		return err
	}
	removed, err := policy(pending)
	if err != nil {
		return err
	}
	// Only the locked candidate verification can reference an already
	// superseded full. Activation and capture always pin the live release.
	if full.Status != model.PlatformArtifactReleaseStatusActive && (candidate == nil || full.Status != model.PlatformArtifactReleaseStatusSuperseded) {
		return ErrConflict
	}
	removal, hash, err := maintenanceRemovalPin(read, prior, base, pending, full, evidence, keys)
	if err != nil {
		return err
	}
	pin := model.PlatformProducerReconfiguration{Operation: "edge_offline", PreviousPolicy: publicationPin(first, base), ServingFull: removal, VerificationEvidenceHash: hash}
	key, err := producerReconfigurationKey(removed, pin)
	if err != nil || key != pending.IdempotencyKey {
		return ErrConflict
	}
	pin = model.PlatformProducerReconfiguration{Operation: maintenanceRecovery, PreviousPolicy: publicationPin(removed, pending), ServingFull: publicationPin(prior, full), VerificationEvidenceHash: evidence}
	key, err = producerReconfigurationKey(restored, pin)
	if err != nil || key != restoreKey || restored.GenerationSequence <= removed.GenerationSequence || removed.GenerationSequence <= first.GenerationSequence ||
		!platformsafety.EvaluateArtifactIntegrity(restored, keys).Pass {
		return ErrConflict
	}

	before, err := platformproducer.Decode(first)
	if err != nil || !hostedPolicyBindingsMatch(prior, before, base.ID) {
		return ErrConflict
	}
	during, err := platformproducer.Decode(removed)
	if err != nil {
		return ErrConflict
	}
	after, err := platformproducer.Decode(restored)
	if err != nil {
		return ErrConflict
	}
	static, err := verifiedProducerInput(read, before.StaticIntentArtifactID, before.StaticIntentDigest, model.PlatformArtifactKindPlatformIntent, before.TargetScope, keys)
	if err != nil {
		return err
	}
	dns := func(p platformproducer.Policy) (model.PlatformArtifact, error) {
		return verifiedProducerInput(read, p.DNSPolicyArtifactID, p.DNSPolicyDigest, model.PlatformArtifactKindPolicySnapshot, before.TargetScope, keys)
	}
	original, err := dns(before)
	if err != nil {
		return err
	}
	retired, err := dns(during)
	if err != nil {
		return err
	}
	current, err := dns(after)
	if err != nil {
		return err
	}
	held, err := platformproducer.ValidateMaintenanceRecovery(before, during, after, static, original, retired, current, prior, candidate)
	if err != nil {
		return err
	}
	if err = requireHostedHandoffDNSExclusion(read, prior, held, keys); err != nil {
		return err
	}
	if candidate != nil {
		return requireHostedHandoffDNSExclusion(read, *candidate, held, keys)
	}
	return nil
}
