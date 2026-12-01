// Package runtimepg owns PostgreSQL runtime record semantics and transactions.
package runtimepg

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"fugue/internal/model"
)

// EnsureManagedShared initializes the platform's shared runtime.
func EnsureManagedShared(ctx context.Context, tx *sql.Tx) error {
	now := time.Now().UTC()
	labelsJSON := []byte(`{"managed":"true"}`)
	_, err := tx.ExecContext(ctx, `
INSERT INTO fugue_runtimes (id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at)
VALUES ($1, NULL, $2, $2, $3, $4, NULL, $5, '', $6, $7, $8, NULL, '', '', '', '', '', NULL, NULL, $9, $10)
ON CONFLICT (id) DO UPDATE SET
	name = EXCLUDED.name,
	machine_name = EXCLUDED.machine_name,
	type = EXCLUDED.type,
	access_mode = EXCLUDED.access_mode,
	public_offer_json = EXCLUDED.public_offer_json,
	pool_mode = EXCLUDED.pool_mode,
	status = EXCLUDED.status,
	endpoint = EXCLUDED.endpoint,
	labels_json = EXCLUDED.labels_json,
	updated_at = EXCLUDED.updated_at
`, model.DefaultManagedRuntimeID, "managed-shared", model.RuntimeTypeManagedShared, model.RuntimeAccessModePlatformShared, model.RuntimePoolModeDedicated, model.RuntimeStatusActive, "in-cluster", labelsJSON, now, now)
	if err != nil {
		return fmt.Errorf("ensure managed shared runtime: %w", err)
	}
	return nil
}

// BackfillMetadata projects legacy machine metadata into runtime records.
func BackfillMetadata(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes AS r
SET machine_name = CASE WHEN r.machine_name = '' THEN m.name ELSE r.machine_name END,
	connection_mode = CASE WHEN r.connection_mode = '' THEN m.connection_mode ELSE r.connection_mode END,
	endpoint = CASE WHEN r.endpoint = '' THEN m.endpoint ELSE r.endpoint END,
	labels_json = CASE WHEN r.labels_json IS NULL THEN m.labels_json ELSE r.labels_json END,
	node_key_id = COALESCE(r.node_key_id, m.node_key_id),
	cluster_node_name = CASE WHEN r.cluster_node_name = '' THEN m.cluster_node_name ELSE r.cluster_node_name END,
	fingerprint_prefix = CASE WHEN r.fingerprint_prefix = '' THEN m.fingerprint_prefix ELSE r.fingerprint_prefix END,
	fingerprint_hash = CASE WHEN r.fingerprint_hash = '' THEN m.fingerprint_hash ELSE r.fingerprint_hash END,
	last_seen_at = COALESCE(r.last_seen_at, m.last_seen_at),
	last_heartbeat_at = COALESCE(r.last_heartbeat_at, m.last_seen_at)
FROM fugue_machines AS m
WHERE m.runtime_id <> ''
  AND r.id = m.runtime_id
`); err != nil {
		return fmt.Errorf("backfill runtime metadata from legacy machines: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET machine_name = CASE WHEN machine_name = '' THEN name ELSE machine_name END,
	connection_mode = CASE
		WHEN connection_mode = '' AND type = $1 THEN 'cluster'
		WHEN connection_mode = '' AND type = $2 THEN 'agent'
		ELSE connection_mode
	END,
	cluster_node_name = CASE
		WHEN cluster_node_name = '' AND type = $1 AND (node_key_id IS NOT NULL OR fingerprint_hash <> '' OR status = $3) THEN name
		ELSE cluster_node_name
	END,
	last_seen_at = COALESCE(last_seen_at, last_heartbeat_at)
`, model.RuntimeTypeManagedOwned, model.RuntimeTypeExternalOwned, model.RuntimeStatusActive); err != nil {
		return fmt.Errorf("normalize runtime metadata defaults: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET access_mode = CASE
	WHEN type = $1 THEN $2
	WHEN access_mode = $2 THEN $2
	WHEN access_mode = $3 THEN $3
	WHEN access_mode = $4 THEN $4
	ELSE $3
END
`, model.RuntimeTypeManagedShared, model.RuntimeAccessModePlatformShared, model.RuntimeAccessModePrivate, model.RuntimeAccessModePublic); err != nil {
		return fmt.Errorf("normalize runtime access mode defaults: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET pool_mode = CASE
	WHEN type = $1 AND pool_mode = $2 THEN $2
	ELSE $3
END
`, model.RuntimeTypeManagedOwned, model.RuntimePoolModeInternalShared, model.RuntimePoolModeDedicated); err != nil {
		return fmt.Errorf("normalize runtime pool mode defaults: %w", err)
	}
	return nil
}
