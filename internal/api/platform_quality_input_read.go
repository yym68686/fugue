package api

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
)

type qualityInputSource struct {
	parent  model.PlatformArtifact
	lkg     model.PlatformLKGSnapshot
	release model.PlatformArtifactRelease
}

func equalPlatformLKGSnapshot(a, b model.PlatformLKGSnapshot) bool {
	return a.ID == b.ID &&
		a.ArtifactID == b.ArtifactID &&
		a.ArtifactKind == b.ArtifactKind &&
		a.Scope == b.Scope &&
		a.ScopeKey == b.ScopeKey &&
		a.SchemaVersion == b.SchemaVersion &&
		a.Generation == b.Generation &&
		a.GenerationSequence == b.GenerationSequence &&
		a.ContentHash == b.ContentHash &&
		equalPlatformArtifactProvenance(a.ArtifactProvenance, b.ArtifactProvenance) &&
		a.VerifiedByReleaseID == b.VerifiedByReleaseID &&
		a.VerificationEvidenceHash == b.VerificationEvidenceHash &&
		equalPlatformArtifactProvenance(a.SnapshotProvenance, b.SnapshotProvenance) &&
		equalTimeExact(a.ExpiresAt, b.ExpiresAt) &&
		equalTimeExact(a.CreatedAt, b.CreatedAt) &&
		equalTimeExact(a.UpdatedAt, b.UpdatedAt)
}

func equalQualityInputSource(a, b qualityInputSource) bool {
	return equalPlatformLKGSnapshot(a.lkg, b.lkg) &&
		equalPlatformArtifactRelease(a.release, b.release) &&
		equalPlatformArtifact(a.parent, b.parent)
}

// Historical quality evidence is optional, but it may be installed only under
// its original positive verified baseline. A newer pending full/gray candidate
// neither lends authority to arbitrary history nor revokes that independent LKG.
func (s *Server) observeQualityInputSource(parent model.PlatformArtifact) (qualityInputSource, error) {
	var source qualityInputSource
	lkg, err := s.store.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, parent.ScopeKey)
	if err != nil || lkg == nil || parent.ArtifactKind != model.PlatformArtifactKindReleaseSet {
		return source, store.ErrConflict
	}
	release, err := s.store.GetPlatformArtifactRelease(lkg.VerifiedByReleaseID)
	if err != nil || release.ArtifactID != lkg.ArtifactID || release.ArtifactID != parent.ID ||
		release.Generation != parent.Generation || release.ArtifactKind != parent.ArtifactKind ||
		release.ScopeKey != parent.ScopeKey ||
		release.ReleaseChannel != model.PlatformArtifactReleaseChannelFull ||
		release.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		release.VerifiedLKGGeneration != parent.Generation || release.VerifiedAt == nil ||
		(release.Status != model.PlatformArtifactReleaseStatusActive && release.Status != model.PlatformArtifactReleaseStatusSuperseded) {
		return source, store.ErrConflict
	}
	// Verify an active full release exists for this scope without reading or
	// decoding the full/gray ReleaseSet artifact bodies.
	_, _, hasFull, err := s.store.GetActivePlatformArtifactWithReader(
		model.PlatformArtifactKindReleaseSet,
		parent.ScopeKey,
		model.PlatformArtifactReleaseChannelFull,
		func(string) (model.PlatformArtifact, error) { return model.PlatformArtifact{}, nil },
	)
	if err != nil || !hasFull ||
		!platformsafety.EvaluatePlatformLKGSnapshot(*lkg, parent, s.bundleKeyring(), time.Now().UTC()).Pass {
		return source, store.ErrConflict
	}
	current, err := s.store.GetPlatformArtifactReadOnly(parent.ID)
	if err != nil || !equalPlatformArtifact(parent, current) || s.store.VerifyPlatformArtifactIntegrity(current) != nil {
		return source, store.ErrConflict
	}
	return qualityInputSource{parent: current, lkg: *lkg, release: release}, nil
}

func (s *Server) checkQualityInputSource(ctx context.Context, source qualityInputSource) error {
	if prepared, err := preparedHistoricalQualityAdmission(ctx, source, false); prepared {
		return err
	}
	return s.store.CheckPlatformInputRead(ctx, []store.PlatformInputReadSelection{{
		ArtifactID: source.parent.ID, ContentHash: source.parent.ContentHash, ReleaseID: source.release.ID,
		LKGKind: source.lkg.ArtifactKind, LKGScope: source.lkg.ScopeKey, LKG: &source.lkg,
	}})
}

func (s *Server) qualityInputSourceUnchanged(ctx context.Context, source qualityInputSource) bool {
	current, err := s.observeQualityInputSource(source.parent)
	return err == nil && ctx.Err() == nil && equalQualityInputSource(source, current)
}
