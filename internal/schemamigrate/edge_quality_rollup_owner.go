package schemamigrate

import (
	"context"
	"database/sql"
	"fmt"

	"fugue/internal/qualityrollup/contract"
)

const EdgeQualityRollupWriterCheckpoint = contract.EdgeQualityRollupWriterCheckpoint

// EnsureEdgeQualityRollupOwnerProjection is a provisioning operation for the
// database schema owner. The observation worker never runs it, and only its
// single-row projection (not the underlying metadata table) is granted.
func EnsureEdgeQualityRollupOwnerProjection(ctx context.Context, db *sql.DB) error {
	statement := fmt.Sprintf(`CREATE OR REPLACE VIEW fugue_edge_quality_rollup_owner
WITH (security_barrier = true) AS
SELECT value AS owner
FROM fugue_meta
WHERE key = '%s'`, contract.ObservationCheckpointKey(EdgeQualityRollupWriterCheckpoint))
	_, err := db.ExecContext(ctx, statement)
	return err
}
