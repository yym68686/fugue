package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/workspacetransfer"
)

// DataMultipartUploadOrigin is private to the API-to-store write path. It
// records only handles actually opened by that request, never client input.
type DataMultipartUploadOrigin struct {
	ObjectKey       string `json:"object_key"`
	UploadID        string `json:"upload_id"`
	PlacementSHA256 string `json:"placement_sha256"`
}

// UpdateDataTransferUploadOrigins commits the plan and its new origin records
// together on the reference-lock session. Updates that merely resume, cancel
// or checkpoint existing handles do not need the origin ledger.
func (s *Store) UpdateDataTransferUploadOrigins(v model.DataTransfer, origins []DataMultipartUploadOrigin) (model.DataTransfer, error) {
	if len(origins) == 0 {
		return s.UpdateDataTransfer(v)
	}
	if v.ID == "" || v.UpdatedAt.IsZero() || v.Direction != model.DataTransferDirectionUpload ||
		(v.Status != model.DataTransferStatusPlanned && v.Status != model.DataTransferStatusRunning) {
		return model.DataTransfer{}, ErrInvalidInput
	}
	batch, err := json.Marshal(origins)
	if err != nil {
		return model.DataTransfer{}, err
	}
	return withTimeoutValue(s, 30*time.Second, func(ctx context.Context) (model.DataTransfer, error) {
		var updated model.DataTransfer
		acquired, err := s.withAdvisoryLock(ctx, DataReferenceLock, func(ctx context.Context, conn *sql.Conn) error {
			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			var retiring bool
			err = tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1 FROM fugue_storage_maintenance_jobs j
	WHERE j.kind='workspace-retire' AND j.scope_id=t.workspace_id AND j.body->>'execute'='true'
)
FROM fugue_data_transfers t WHERE t.id=$1 AND t.workspace_id=$2`, v.ID, v.WorkspaceID).Scan(&retiring)
			if err != nil {
				return mapDBErr(err)
			}
			if retiring {
				return ErrDataWorkspaceRetiring
			}
			next, err := workspacetransfer.Update(ctx, tx, v)
			if err != nil {
				return err
			}
			var accepted bool
			if err := tx.QueryRowContext(ctx, `
SELECT fugue_workspace_upload_origin.record_v1($1,$2,$3::jsonb)`, next.ID, next.UpdatedAt, batch).Scan(&accepted); err != nil {
				return fmt.Errorf("persist multipart upload origin: %w", err)
			}
			if !accepted {
				return ErrConflict
			}
			if err := tx.Commit(); err != nil {
				return err
			}
			updated = next
			return nil
		})
		if err == nil && !acquired {
			err = ErrConflict
		}
		return updated, err
	})
}
