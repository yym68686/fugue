package store

import (
	"context"
	"database/sql"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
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

// Rebuild both exact activation keys. The current producer was authorized
// against this full, but never replaced it. A restored policy cannot inherit
// another producer's unrelated full or silently cross a new LKG.
func validateMaintenanceRecovery(read dnsRouteSourceReader, prior model.PlatformArtifact, full model.PlatformArtifactRelease, pending model.PlatformArtifactRelease, restored model.PlatformArtifact, evidence, restoreKey string, keys bundleauth.Keyring, candidate *model.PlatformArtifact) error {
	base, err := read.release(prior.Metadata[platformproducer.PolicyReleaseMetadata])
	if err != nil || base.ID != prior.Metadata[platformproducer.PolicyReleaseMetadata] || base.Status != model.PlatformArtifactReleaseStatusSuperseded ||
		base.LaneKey != platformsafety.ReleaseLaneKey(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow") ||
		base.LaneKey != pending.LaneKey || base.FencingToken <= 0 || pending.FencingToken != base.FencingToken+1 ||
		!producerOwnsPublication(full) || full.ArtifactID != prior.ID || full.ReleasedAt.Before(base.ReleasedAt) || full.ReleasedAt.After(pending.ReleasedAt) {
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
	pin := model.PlatformProducerReconfiguration{Operation: "edge_offline", PreviousPolicy: publicationPin(first, base), ServingFull: publicationPin(prior, full), VerificationEvidenceHash: evidence}
	key, err := producerReconfigurationKey(removed, pin)
	if err != nil || key != pending.IdempotencyKey {
		return ErrConflict
	}
	pin.Operation, pin.PreviousPolicy = maintenanceRecovery, publicationPin(removed, pending)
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
