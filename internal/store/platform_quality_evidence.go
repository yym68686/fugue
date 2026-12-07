package store

import (
	"context"
	"io"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func (s *Store) WritePlatformQualityEvidenceMetrics(w io.Writer) {
	s.qualityEvidence.WriteMetrics(w)
}

// EnsurePlatformCompilationInputsContext preserves old double-write contracts
// verbatim. Only the explicitly selected v38 contract omits the complete input.
func (s *Store) EnsurePlatformCompilationInputsContext(ctx context.Context, c platformconfig.CompileResult) error {
	if c.Lineage.CompilerVersion != platformconfig.CompactOnlyInputCompilerVersion {
		return s.EnsurePlatformCompilerInputPairContext(ctx, c.InputSnapshot, c.Lineage.InputSnapshotDigest, c.RuntimeInput, c.Lineage.RuntimeInputDigest)
	}
	if c.RuntimeInput == nil || c.QualityInput == nil {
		return ErrInvalidInput
	}
	for _, check := range []struct {
		input  platformconfig.RuntimeSnapshot
		digest string
	}{
		{c.InputSnapshot, c.Lineage.InputSnapshotDigest},
		{platformconfig.ConfigurationRuntimeInput(c.InputSnapshot), c.Lineage.RuntimeInputDigest},
		{*c.RuntimeInput, c.Lineage.RuntimeInputDigest},
		{platformconfig.QualityEvidenceInput(c.InputSnapshot), c.ReleaseArtifact.Metadata[platformconfig.QualityEvidenceDigestMetadata]},
		{*c.QualityInput, c.ReleaseArtifact.Metadata[platformconfig.QualityEvidenceDigestMetadata]},
	} {
		digest, err := platformconfig.RuntimeSnapshotDigest(check.input)
		if err != nil || digest != check.digest {
			return ErrConflict
		}
	}
	if err := s.EnsurePlatformCompilerInputContext(ctx, *c.RuntimeInput, c.Lineage.RuntimeInputDigest); err != nil {
		return err
	}
	// Comparison history is optional. Its bounded transaction reports failures
	// through metrics, but cannot make an otherwise durable operational input
	// unavailable or force a producer to reuse old observations.
	release, err := s.holdProducerWriteLane(ctx, true)
	if err != nil {
		return err
	}
	defer release()
	_ = s.qualityEvidence.Admit(ctx, producerWriteStarter{s}, *c.QualityInput, c.ReleaseArtifact.Metadata[platformconfig.QualityEvidenceDigestMetadata], time.Now().UTC())
	return nil
}

// GetPlatformArtifactQualityInputContext never uses the compact input as a
// substitute for missing raw quality evidence. The caller independently admits
// and rechecks the selected publication; this pool confers no serving authority.
func (s *Store) GetPlatformArtifactQualityInputContext(ctx context.Context, a model.PlatformArtifact, needed func(CompilerDNSSelectionSummary) bool) (result CompilerInputDNSSelections, resultErr error) {
	defer func() {
		if resultErr != nil {
			s.qualityEvidence.RecordReadFailure()
		}
	}()
	retained, err := platformconfig.ArtifactRetainsOriginalInput(a)
	if err != nil || s.VerifyPlatformArtifactIntegrity(a) != nil {
		return CompilerInputDNSSelections{}, ErrConflict
	}
	if retained {
		return s.GetPlatformCompilerInputDNSSelectionsContext(ctx, a.Metadata["input_snapshot_digest"], needed)
	}
	digest := a.Metadata[platformconfig.QualityEvidenceDigestMetadata]
	snapshot, err := s.qualityEvidence.Read(ctx, s.db, digest, a.Metadata["intent_generation"], a.Metadata["policy_generation"])
	if err != nil {
		return CompilerInputDNSSelections{}, err
	}
	return selectCompilerDNSObservations(snapshot, needed), nil
}

// CheckPlatformQualityEvidenceAvailable verifies that an already-verified
// non-retained quality evidence object still exists and is unexpired.
func (s *Store) CheckPlatformQualityEvidenceAvailable(ctx context.Context, a model.PlatformArtifact) error {
	retained, err := platformconfig.ArtifactRetainsOriginalInput(a)
	if err != nil || s.VerifyPlatformArtifactIntegrity(a) != nil {
		return ErrConflict
	}
	if retained {
		return nil
	}
	digest := a.Metadata[platformconfig.QualityEvidenceDigestMetadata]
	if digest == "" {
		return ErrNotFound
	}
	if err := s.qualityEvidence.CheckAvailable(ctx, s.db, digest); err != nil {
		s.qualityEvidence.RecordReadFailure()
		return err
	}
	return nil
}
