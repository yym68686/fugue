package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"fugue/internal/gatepolicy"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
)

// RefreshAutomationShadowGate projects the verified restart gate without giving
// the worker signing authority. It refreshes only while the Controller is active.
func (s *Store) RefreshAutomationShadowGate(ctx context.Context) error {
	if err := s.ensureDatabaseReady(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('fugue_automation_shadow.gate_policy_v1') IS NOT NULL`).Scan(&installed); err != nil || !installed {
		return err
	}
	lkg, err := pgGetPlatformLKGForUpdate(ctx, tx, model.PlatformArtifactKindGatePolicyRegistry, "global")
	if err != nil {
		return err
	}
	var verified model.PlatformArtifact
	now := time.Now().UTC()
	validUntil := now.Add(2 * time.Minute)
	if lkg != nil {
		artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, lkg.ArtifactID, false)
		if err != nil {
			return err
		}
		if artifact.Status == model.PlatformArtifactStatusValidated &&
			platformsafety.EvaluatePlatformLKGSnapshot(*lkg, artifact, s.platformArtifactSigningKeyring(), now).Pass {
			verified = artifact
			if lkg.ExpiresAt.Before(validUntil) {
				validUntil = lkg.ExpiresAt
			}
		}
	}
	policy, found := gatepolicy.ByID(gatepolicy.ResolveRegistry(verified), "automation.app-restart")
	if !found {
		return fmt.Errorf("compiled restart gate is missing")
	}
	raw, err := marshalJSON(policy)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_automation_shadow.gate_policy_v1 (source, policy, valid_until)
VALUES (fugue_automation_shadow.gate_policy_source_v1(), $1::jsonb, $2)
ON CONFLICT (singleton) DO UPDATE
SET source = EXCLUDED.source, policy = EXCLUDED.policy, valid_until = EXCLUDED.valid_until
`, raw, validUntil); err != nil {
		return fmt.Errorf("publish automation shadow gate: %w", err)
	}
	return tx.Commit()
}
