// Package checkpointpg exposes only the named route recovery checkpoint
// capability. Its caller does not need access to the shared metadata table.
package checkpointpg

import (
	"context"
	"database/sql"
	"strings"

	"fugue/internal/platformproducer"
)

const keyPrefix = "edge-offline-recovery/"

// Declaration accepts only the base recovery key, not report/round keys.
// Whether a declaration is route-only is decided by the verified release
// when it registers the declaration, not by parsing a hash.
func Declaration(key string) (string, bool) {
	digest, ok := strings.CutPrefix(key, keyPrefix)
	return digest, ok && platformproducer.ValidDigest(digest)
}

type Reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type Snapshot struct {
	Payload  []byte
	Revision int64
	Armed    bool
}

func Read(ctx context.Context, db Reader, declaration string) (Snapshot, error) {
	var payload sql.NullString
	var revision int64
	err := db.QueryRowContext(ctx, `SELECT payload, revision FROM fugue_platform_ownership.read_route_checkpoint_v1($1)`, declaration).Scan(&payload, &revision)
	if err == sql.ErrNoRows {
		return Snapshot{}, nil
	}
	if err != nil {
		return Snapshot{}, err
	}
	snapshot := Snapshot{Revision: revision, Armed: true}
	if payload.Valid {
		snapshot.Payload = []byte(payload.String)
	}
	return snapshot, nil
}

func Put(ctx context.Context, tx *sql.Tx, declaration string, epoch int64, previous Snapshot, next []byte) (bool, error) {
	if !previous.Armed || epoch < 1 {
		return false, nil
	}
	var updated bool
	err := tx.QueryRowContext(ctx, `SELECT fugue_platform_ownership.put_route_checkpoint_v1($1,$2,$3,$4)`,
		declaration, epoch, previous.Revision, string(next)).Scan(&updated)
	return updated, err
}
