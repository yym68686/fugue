// Package edgecredentials owns scoped identity lookup and node updater tokens.
package edgecredentials

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

func Lookup(ctx context.Context, db *sql.DB, secret string) (edgeID, groupID string, found bool, err error) {
	err = db.QueryRowContext(ctx, `
SELECT id, edge_group_id
FROM fugue_edge_nodes
WHERE token_hash = $1 AND token_hash <> ''
`, model.HashSecret(secret)).Scan(&edgeID, &groupID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return edgeID, groupID, true, nil
}

func IssueForUpdater(ctx context.Context, db *sql.DB, request contract.NodeUpdaterEdgeToken) (prefix, token string, err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", "", err
	}
	defer tx.Rollback()
	secret := model.NewSecret("fugue_edge")
	now := time.Now().UTC()
	prefix, hash := model.SecretPrefix(secret), model.HashSecret(secret)
	var written string
	if request.Existing {
		// Credential rotation owns neither serving observations nor placement.
		err = tx.QueryRowContext(ctx, `UPDATE fugue_edge_nodes
SET workload_mode=$4, token_prefix=$5, token_hash=$6, updated_at=$7
WHERE id=$1 AND edge_group_id=$2 AND btrim(token_prefix)=$3
  AND (lower(btrim(workload_mode))=$4
    OR (NOT healthy AND last_heartbeat_at IS NULL AND route_bundle_version=''))
RETURNING token_prefix`, request.EdgeID, request.GroupID, request.ObservedTokenPrefix,
			model.EdgeWorkloadModeDynamic, prefix, hash, now).Scan(&written)
	} else {
		if _, err = tx.ExecContext(ctx, `INSERT INTO fugue_edge_groups (id, region, country, status, created_at, updated_at)
VALUES ($1, $2, $3, '', $4, $4) ON CONFLICT (id) DO NOTHING`,
			request.GroupID, request.Region, request.Country, now); err != nil {
			return "", "", err
		}
		err = tx.QueryRowContext(ctx, `INSERT INTO fugue_edge_nodes
(id, edge_group_id, workload_mode, canary_state, canary_weight, region, country,
 public_ipv4, public_ipv6, status, token_prefix, token_hash, created_at, updated_at)
VALUES ($1, $2, $3, $4, 1, $5, $6, $7, $8, $9, $10, $11, $12, $12)
ON CONFLICT (id) DO NOTHING RETURNING token_prefix`, request.EdgeID, request.GroupID,
			model.EdgeWorkloadModeDynamic, model.EdgeCanaryStateJoined, request.Region, request.Country,
			request.PublicIPv4, request.PublicIPv6, model.EdgeHealthUnknown, prefix, hash, now).Scan(&written)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", contract.ErrConflict
	}
	if err != nil {
		return "", "", err
	}
	if err := tx.Commit(); err != nil {
		return "", "", err
	}
	return written, secret, nil
}
