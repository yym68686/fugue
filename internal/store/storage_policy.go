package store

import (
	"context"
	"time"

	"fugue/internal/inputhistory"
	"fugue/internal/store/internal/storagepolicy"
)

type StoragePolicy = storagepolicy.Policy

func (s *Store) StoragePolicy() StoragePolicy {
	return s.storagePolicy.Policy()
}

func ParseStoragePolicy(raw []byte) (StoragePolicy, error) {
	return storagepolicy.Parse(raw)
}

func (s *Store) RunStoragePolicy(ctx context.Context, path string) {
	if path == "" {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		s.storagePolicy.Refresh(path, s.db)
		s.lifecycle.Refresh(ctx, s.db)
		if s.db != nil && s.storagePolicy.ArtifactReferencesEnabled() {
			rows, err := s.deduplicatePlatformArtifactContent(ctx)
			s.storagePolicy.RecordArtifactDedupe(rows, err != nil)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Store) compilerInputBlockProfile() (minimum, boundaryBits int) {
	policy := s.storagePolicy.Blocks()
	if policy.Version != 1 {
		return sharedBlockMin, 0
	}
	return policy.MinimumBytes, policy.BoundaryBits
}

func (s *Store) StorageObservation(ctx context.Context, storagePolicyPath string) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	status := s.storagePolicy.Snapshot()
	out := map[string]any{"schema": "fugue.storage.observation.v1", "observed_at": time.Now().UTC(), "policy": status.Policy, "policy_loaded_at": status.LoadedAt, "policy_read_failed": status.ReadFailed, "compiler_input_chunk_bytes": inputChunkBytes, "compiler_input_database_writer_limit": 1}
	out["compiler_input_codec"] = status.Codec.Policy
	out["compiler_input_codec_read_failed"] = status.Codec.ReadFailed
	out["compiler_input_codec_observed_at"] = status.Codec.ObservedAt
	out["compiler_input_shared"] = status.Shared.Policy
	out["compiler_input_shared_read_failed"] = status.Shared.ReadFailed
	out["compiler_input_shared_observed_at"] = status.Shared.ObservedAt
	out["compiler_input_shared_activity"] = sharedInputObservation()
	out["compiler_input_read_formats"] = []string{inputFormatV1, inputFormatCodecV2, inputFormatSharedV3, inputFormatSeparatedV4}
	out["compiler_input_separated"] = status.Separated.Policy
	out["compiler_input_separated_read_failed"] = status.Separated.ReadFailed
	out["compiler_input_separated_activity"] = separatedInputObservation()
	out["artifact_content_references"] = status.ArtifactReferences.Policy
	out["artifact_content_references_read_failed"] = status.ArtifactReferences.ReadFailed
	out["artifact_content_deduplicated_rows"] = status.ArtifactDedupeRows
	out["artifact_content_deduplicate_failed"] = status.ArtifactDedupeFailed
	out["compiler_input_blocks"] = status.Blocks
	out["compiler_input_blocks_read_failed"] = status.BlocksReadFailed
	out["compiler_input_writer_activity"] = compilerInputWriterStats.snapshot()
	out["compiler_input_writer_diagnostic"] = compilerInputWriterStats.diagnosticSnapshot()
	out["platform_mutations"] = platformMutationObservations.snapshot()
	capabilities, err := inputhistory.BinaryCapabilities("store")
	if err != nil {
		return nil, err
	}
	out["compiler_input_history_capabilities"] = capabilities
	out["observation_retention"] = s.heartbeatRetentionObservation(ctx, storagePolicyPath)
	out["storage_lifecycle"] = s.StorageLifecycleObservation()
	if s.db != nil {
		out["database_pool"] = s.db.Stats()
	}
	return out, nil
}
