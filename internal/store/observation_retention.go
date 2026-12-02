package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/observationstorage"
)

const (
	observationSampleRetentionOwnerKey = "observation-sample-retention-writer/v1"
	observationSampleRetentionDemand   = "observation-sample-retention-demand/v1/"
	networkSampleRetention             = observationstorage.NetworkSampleRetention
	performanceSampleRetention         = observationstorage.PerformanceSampleRetention
	resourceUsageSampleRetention       = observationstorage.ResourceUsageSampleRetention
)

var errUnrecognizedSampleRetentionWriter = errors.New("unrecognized sample retention writer")

// Read ownership under the foreground transaction's shared cutover lock.
func apiOwnsObservationSampleRetention(ctx context.Context, tx *sql.Tx) (bool, error) {
	var owner string
	err := tx.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, observationCheckpointKey(observationSampleRetentionOwnerKey)).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if owner != "worker" {
		return false, errUnrecognizedSampleRetentionWriter
	}
	return false, nil
}

func beginObservationSampleIngestion(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	// The owner must be read from a fresh snapshot after acquiring the
	// shared lock, even if the connection has a different default isolation.
	return db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// Admission still inserts samples when the exclusive transfer lock is held.
// Existing ingestion paths share this lock only for their optional delete;
// none can carry stale API ownership across a transfer and commit a delete.
// The handoff must acquire it exclusively, as well as the old timer lock.
func apiMayPruneDuringSampleIngestion(ctx context.Context, tx *sql.Tx, target string, pruneBefore time.Time) (bool, error) {
	key := observationCheckpointKey(observationSampleRetentionOwnerKey)
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, key).Scan(&locked); err != nil || !locked {
		return false, err
	}
	allowed, err := apiOwnsObservationSampleRetention(ctx, tx)
	if errors.Is(err, errUnrecognizedSampleRetentionWriter) {
		// A corrupt owner must stop deletion, not stop collection. The
		// independent sample worker reports the invalid value.
		return false, nil
	}
	if err != nil || allowed {
		return allowed, err
	}
	// With the independent writer selected, submit the cutoff durably in
	// the same transaction as ingestion. Do not turn the foreground's
	// one-hour/seven-day cutoffs into a continuously advancing wall-clock
	// deadline when a producer is idle. Flooring the demand to a minute
	// deliberately retains up to one extra minute, never less.
	cutoff := pruneBefore.UTC().Truncate(time.Minute).Unix()
	key = observationCheckpointKey(observationSampleRetentionDemand + target)
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_meta AS demand (key,value)
SELECT $1,$2::bigint::text
WHERE NOT EXISTS (SELECT 1 FROM fugue_meta WHERE key=$1 AND
  CASE WHEN value ~ '^-?[0-9]{1,12}$' THEN value::bigint END >= $2::bigint)
  AND pg_try_advisory_xact_lock(hashtextextended($1,0))
ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value
WHERE COALESCE(CASE WHEN demand.value ~ '^-?[0-9]{1,12}$' THEN demand.value::bigint END < $2::bigint,true)`, key, cutoff)
	return false, err
}
