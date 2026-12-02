package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

// RefreshPassiveASNClientMapping verifies the producer gate and its exact
// pinned client input without extending signing trust to the observer.
func (s *Store) RefreshPassiveASNClientMapping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var releaseID, gateID string
	var version, fence int64
	var observed time.Time
	err = tx.QueryRowContext(ctx, `SELECT id,artifact_id,version,fencing_token,statement_timestamp()
		FROM fugue_platform_artifact_releases
		WHERE artifact_kind=$1 AND scope_key=$2 AND release_channel=$3 AND status=$4`,
		model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope,
		model.PlatformArtifactReleaseChannelShadow, model.PlatformArtifactReleaseStatusActive).
		Scan(&releaseID, &gateID, &version, &fence, &observed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // No authority; the restricted reader cannot see a previous projection.
	}
	if err != nil {
		return err
	}
	gate, err := pgGetPlatformArtifactForUpdate(ctx, tx, gateID, false)
	if err != nil {
		return err
	}
	if gate.ID != gateID || gate.ScopeKey != platformproducer.Scope {
		return ErrConflict
	}
	keys := s.platformArtifactSigningKeyring()
	trusted := func(a model.PlatformArtifact) bool {
		return platformsafety.EvaluateArtifactIntegrity(a, keys).Pass
	}
	policy, err := evidence.MappingPolicy(gate, trusted)
	if err != nil {
		return err
	}
	clients := []platformconfig.DNSClientPolicy{}
	var sourceID, sourceDigest, sourceProvenance *string
	if policy.DNSPolicyArtifactID != "" {
		source, err := pgGetPlatformArtifactForUpdate(ctx, tx, policy.DNSPolicyArtifactID, false)
		if err != nil {
			return err
		}
		approved, err := evidence.MappingClients(policy, source, trusted)
		if err != nil {
			return err
		}
		clients = append(clients, approved...)
		raw, err := json.Marshal(source.Provenance)
		if err != nil {
			return err
		}
		provenance := string(raw)
		sourceID, sourceDigest, sourceProvenance = &source.ID, &source.ContentHash, &provenance
	}
	raw, err := json.Marshal(clients)
	if err != nil {
		return err
	}
	gateProvenance, err := json.Marshal(gate.Provenance)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_passive_asn.client_mapping AS current
		(singleton, release_id, release_version, release_fence, gate_id, gate_digest, gate_provenance,
		 source_id, source_digest, source_provenance, observed_at, policies)
		VALUES (true,$1,$2,$3,$4,$5,$6::jsonb,$7,$8,$9::jsonb,$10,$11::jsonb)
		ON CONFLICT (singleton) DO UPDATE SET release_id=EXCLUDED.release_id,
			release_version=EXCLUDED.release_version,release_fence=EXCLUDED.release_fence,
			gate_id=EXCLUDED.gate_id,gate_digest=EXCLUDED.gate_digest,gate_provenance=EXCLUDED.gate_provenance,
			source_id=EXCLUDED.source_id,source_digest=EXCLUDED.source_digest,source_provenance=EXCLUDED.source_provenance,
			observed_at=EXCLUDED.observed_at,policies=EXCLUDED.policies
		WHERE current.observed_at < EXCLUDED.observed_at`,
		releaseID, version, fence, gateID, gate.ContentHash, string(gateProvenance),
		sourceID, sourceDigest, sourceProvenance, observed, string(raw)); err != nil {
		return err
	}
	return tx.Commit()
}
