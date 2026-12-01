package runtimepg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

type runtimeQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

const runtimeColumns = `id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at`

func Get(ctx context.Context, db *sql.DB, id string) (model.Runtime, error) {
	return readRuntime(ctx, db, id, false)
}

func GetTx(ctx context.Context, tx *sql.Tx, id string, forUpdate bool) (model.Runtime, error) {
	return readRuntime(ctx, tx, id, forUpdate)
}

func readRuntime(ctx context.Context, queryer runtimeQueryer, id string, forUpdate bool) (model.Runtime, error) {
	query := `
SELECT ` + runtimeColumns + `
FROM fugue_runtimes
WHERE id = $1
`
	if forUpdate {
		query += ` FOR UPDATE`
	}
	runtimeObj, err := ScanRuntime(queryer.QueryRowContext(ctx, query, id))
	return runtimeObj, mapRuntimeError(err)
}

func InsertTx(ctx context.Context, tx *sql.Tx, runtimeObj model.Runtime) error {
	labelsJSON, err := marshalRuntimeJSON(runtimeObj.Labels)
	if err != nil {
		return err
	}
	publicOfferJSON, err := marshalRuntimeJSON(runtimeObj.PublicOffer)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO fugue_runtimes (`+runtimeColumns+`)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
`, runtimeObj.ID, nullIfEmpty(runtimeObj.TenantID), runtimeObj.Name, runtimeObj.MachineName, runtimeObj.Type,
		NormalizeAccessMode(runtimeObj.Type, runtimeObj.AccessMode), publicOfferJSON,
		model.NormalizeRuntimePoolMode(runtimeObj.Type, runtimeObj.PoolMode), runtimeObj.ConnectionMode,
		runtimeObj.Status, runtimeObj.Endpoint, labelsJSON, nullIfEmpty(runtimeObj.NodeKeyID),
		runtimeObj.ClusterNodeName, runtimeObj.FingerprintPrefix, runtimeObj.FingerprintHash,
		runtimeObj.AgentKeyPrefix, runtimeObj.AgentKeyHash, runtimeObj.LastSeenAt, runtimeObj.LastHeartbeatAt,
		runtimeObj.CreatedAt, runtimeObj.UpdatedAt)
	return mapRuntimeError(err)
}

func UpdateTx(ctx context.Context, tx *sql.Tx, runtimeObj model.Runtime) error {
	labelsJSON, err := marshalRuntimeJSON(runtimeObj.Labels)
	if err != nil {
		return err
	}
	publicOfferJSON, err := marshalRuntimeJSON(runtimeObj.PublicOffer)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET name = $2,
	machine_name = $3,
	type = $4,
	access_mode = $5,
	public_offer_json = $6,
	pool_mode = $7,
	connection_mode = $8,
	status = $9,
	endpoint = $10,
	labels_json = $11,
	node_key_id = $12,
	cluster_node_name = $13,
	fingerprint_prefix = $14,
	fingerprint_hash = $15,
	agent_key_prefix = $16,
	agent_key_hash = $17,
	last_seen_at = $18,
	last_heartbeat_at = $19,
	updated_at = $20
WHERE id = $1
`, runtimeObj.ID, runtimeObj.Name, runtimeObj.MachineName, runtimeObj.Type,
		NormalizeAccessMode(runtimeObj.Type, runtimeObj.AccessMode), publicOfferJSON,
		model.NormalizeRuntimePoolMode(runtimeObj.Type, runtimeObj.PoolMode), runtimeObj.ConnectionMode,
		runtimeObj.Status, runtimeObj.Endpoint, labelsJSON, nullIfEmpty(runtimeObj.NodeKeyID),
		runtimeObj.ClusterNodeName, runtimeObj.FingerprintPrefix, runtimeObj.FingerprintHash,
		runtimeObj.AgentKeyPrefix, runtimeObj.AgentKeyHash, runtimeObj.LastSeenAt, runtimeObj.LastHeartbeatAt,
		runtimeObj.UpdatedAt); err != nil {
		return fmt.Errorf("update runtime %s: %w", runtimeObj.ID, err)
	}
	return nil
}

func DeleteAccessGrantsTx(ctx context.Context, tx *sql.Tx, id string) error {
	if strings.TrimSpace(id) == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_runtime_access_grants
WHERE runtime_id = $1
`, id); err != nil {
		return fmt.Errorf("delete runtime access grants for %s: %w", id, err)
	}
	return nil
}

func DeleteTx(ctx context.Context, tx *sql.Tx, id string) error {
	if strings.TrimSpace(id) == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
DELETE FROM fugue_runtimes
WHERE id = $1
`, id); err != nil {
		return fmt.Errorf("delete runtime %s: %w", id, err)
	}
	return nil
}

func AuthenticateTx(ctx context.Context, tx *sql.Tx, keyHash string) (model.Runtime, error) {
	runtimeObj, err := ScanRuntime(tx.QueryRowContext(ctx, `
UPDATE fugue_runtimes
SET last_seen_at = NOW(),
	last_heartbeat_at = NOW(),
	status = $2,
	updated_at = NOW()
WHERE agent_key_hash = $1
RETURNING `+runtimeColumns, keyHash, model.RuntimeStatusActive))
	return runtimeObj, mapRuntimeError(err)
}

func UpdateHeartbeatTx(ctx context.Context, tx *sql.Tx, id, endpoint string) (model.Runtime, error) {
	runtimeObj, err := ScanRuntime(tx.QueryRowContext(ctx, `
UPDATE fugue_runtimes
SET last_heartbeat_at = NOW(),
	last_seen_at = NOW(),
	status = $2,
	updated_at = NOW(),
	endpoint = CASE WHEN $3 <> '' THEN $3 ELSE endpoint END
WHERE id = $1
RETURNING `+runtimeColumns, id, model.RuntimeStatusActive, endpoint))
	return runtimeObj, mapRuntimeError(err)
}

func MarkOfflineStaleTx(ctx context.Context, tx *sql.Tx, cutoff time.Time) (int, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT id
FROM fugue_runtimes
WHERE type <> $1
  AND type <> $4
  AND status <> $2
  AND (last_heartbeat_at IS NULL OR last_heartbeat_at < $3)
FOR UPDATE
`, model.RuntimeTypeManagedShared, model.RuntimeStatusOffline, cutoff, model.RuntimeTypeManagedOwned)
	if err != nil {
		return 0, fmt.Errorf("query stale runtimes: %w", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return 0, fmt.Errorf("scan stale runtime id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate stale runtimes: %w", err)
	}
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_runtimes
SET status = $2, updated_at = NOW()
WHERE id = $1
`, id, model.RuntimeStatusOffline); err != nil {
			return 0, fmt.Errorf("mark runtime %s offline stale: %w", id, err)
		}
	}
	return len(ids), nil
}

func GrantAccessTx(ctx context.Context, tx *sql.Tx, runtimeID, tenantID string, now time.Time) (model.RuntimeAccessGrant, error) {
	grant, err := ScanAccessGrant(tx.QueryRowContext(ctx, `
INSERT INTO fugue_runtime_access_grants (runtime_id, tenant_id, created_at, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (runtime_id, tenant_id) DO UPDATE SET
	updated_at = EXCLUDED.updated_at
RETURNING runtime_id, tenant_id, created_at, updated_at
`, runtimeID, tenantID, now, now))
	if err != nil {
		return model.RuntimeAccessGrant{}, fmt.Errorf("grant runtime access: %w", err)
	}
	return grant, nil
}

func RevokeAccessTx(ctx context.Context, tx *sql.Tx, runtimeID, tenantID string) (bool, error) {
	result, err := tx.ExecContext(ctx, `
DELETE FROM fugue_runtime_access_grants
WHERE runtime_id = $1
  AND tenant_id = $2
`, runtimeID, tenantID)
	if err != nil {
		return false, fmt.Errorf("revoke runtime access: %w", err)
	}
	rowsAffected, _ := result.RowsAffected()
	return rowsAffected > 0, nil
}

func mapRuntimeError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return storecontract.ErrNotFound
	}
	var postgres *pgconn.PgError
	if errors.As(err, &postgres) && (postgres.Code == "23505" || postgres.Code == "40001") {
		return storecontract.ErrConflict
	}
	return err
}

func nullIfEmpty(value string) any {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	return value
}

func marshalRuntimeJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return raw, nil
}
