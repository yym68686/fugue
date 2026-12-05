package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/model"
)

// RecordAppSourceSyncCheck writes runtime facts only. Compare the source and
// previous check state so a late response cannot undo a rebind, resume, or newer
// observation. In particular, this never rewrites spec/source or app.updated_at.
func (s *Store) RecordAppSourceSyncCheck(ctx context.Context, app model.App, observed *model.AppSourceSyncStatus) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if app.ID == "" || observed == nil || observed.LastCheckedAt == nil {
		return false, ErrInvalidInput
	}
	source := model.AppOriginSource(app)
	if source == nil {
		return false, ErrInvalidInput
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	sourceJSON, err := json.Marshal(source)
	if err != nil {
		return false, err
	}
	previousJSON, err := json.Marshal(app.Status.SourceSync)
	if err != nil {
		return false, err
	}
	next := model.CloneAppSourceSyncStatus(observed)
	if previous := app.Status.SourceSync; previous != nil && previous.Provider == next.Provider {
		next.LastReleaseOperationID = previous.LastReleaseOperationID
		next.LastReleaseCommitSHA = previous.LastReleaseCommitSHA
	}
	observedJSON, err := json.Marshal(next)
	if err != nil {
		return false, err
	}
	result, err := s.db.ExecContext(ctx, `UPDATE fugue_apps
SET status_json = jsonb_set(COALESCE(NULLIF(status_json, 'null'::jsonb), '{}'::jsonb), '{source_sync}', $2::jsonb)
WHERE id = $1
  AND COALESCE(source_json->'origin_source', source_json->'build_source', source_json) = $3::jsonb
  AND COALESCE(status_json->'source_sync', 'null'::jsonb) = $4::jsonb`, app.ID, observedJSON, sourceJSON, previousJSON)
	if err != nil {
		return false, fmt.Errorf("record source check: %w", err)
	}
	n, err := result.RowsAffected()
	return n == 1, err
}
