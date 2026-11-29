// Package edgecredentials reads the scoped identity bound to an edge credential.
package edgecredentials

import (
	"context"
	"database/sql"
	"errors"

	"fugue/internal/model"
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
