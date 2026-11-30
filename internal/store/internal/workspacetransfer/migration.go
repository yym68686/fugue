package workspacetransfer

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

// Complete commits the terminal record and an optional backend swap together.
// The caller holds the workspace reference fence until the transaction commits.
func Complete(db *sql.DB, workspace model.DataWorkspace, transfer model.DataTransfer, cutover bool, snapshotIDs []string) (model.DataTransfer, error) {
	if transfer.ID == "" || transfer.WorkspaceID != workspace.ID || transfer.Direction != model.DataTransferDirectionMigrate ||
		transfer.Status != model.DataTransferStatusCompleted || transfer.UpdatedAt.IsZero() {
		return model.DataTransfer{}, storecontract.ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return model.DataTransfer{}, err
	}
	defer tx.Rollback()
	current, err := Read(ctx, tx, transfer.ID, true)
	if err != nil {
		return model.DataTransfer{}, err
	}
	if current.WorkspaceID != workspace.ID || current.TenantID != workspace.TenantID || current.Direction != model.DataTransferDirectionMigrate ||
		current.Source != transfer.Source || current.Target != transfer.Target || current.Status != model.DataTransferStatusRunning ||
		!current.UpdatedAt.Equal(transfer.UpdatedAt) || current.BytesDone != transfer.BytesDone || current.FilesDone != transfer.FilesDone {
		return model.DataTransfer{}, storecontract.ErrConflict
	}
	if cutover {
		if current.Source != workspace.StorageBackendID || current.FilesDone != current.FilesTotal || current.BytesDone != current.BytesTotal {
			return model.DataTransfer{}, storecontract.ErrConflict
		}
		// The reference lock excludes new snapshots until commit. An ID
		// identifies an immutable manifest. Deleted snapshots are harmless.
		var uncovered bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
SELECT 1 FROM fugue_data_snapshots WHERE workspace_id=$1 AND deleted_at IS NULL
AND NOT (id=ANY(COALESCE($2::text[], ARRAY[]::text[])))
)`, workspace.ID, snapshotIDs).Scan(&uncovered); err != nil {
			return model.DataTransfer{}, err
		}
		if uncovered {
			return model.DataTransfer{}, storecontract.ErrConflict
		}
		if err := requireCopiedObjectCoverage(ctx, tx, workspace.ID, current.ID); err != nil {
			return model.DataTransfer{}, err
		}
		if err := requireNoActiveWorkspaceTransfers(ctx, tx, workspace.ID, current.ID); err != nil {
			return model.DataTransfer{}, err
		}
		if _, err := swapDataWorkspaceBackend(ctx, tx, workspace, current.Target); err != nil {
			return model.DataTransfer{}, err
		}
	}
	current.Status = transfer.Status
	current.StartedAt = transfer.StartedAt
	current.FinishedAt = transfer.FinishedAt
	current.Message = transfer.Message
	updated, err := UpdateMigration(ctx, tx, current)
	if err != nil {
		return model.DataTransfer{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.DataTransfer{}, mapDBErr(err)
	}
	return updated, nil
}

type RollbackResult struct {
	Workspace model.DataWorkspace
	Transfer  model.DataTransfer
}

// Rollback commits the rollback record and the backend swap together.
// The caller holds the workspace reference fence until the transaction commits.
func Rollback(db *sql.DB, workspace model.DataWorkspace, transferID string) (RollbackResult, error) {
	if strings.TrimSpace(transferID) == "" {
		return RollbackResult{}, storecontract.ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return RollbackResult{}, err
	}
	defer tx.Rollback()
	migration, err := Read(ctx, tx, strings.TrimSpace(transferID), true)
	if err != nil {
		return RollbackResult{}, err
	}
	if migration.WorkspaceID != workspace.ID || migration.TenantID != workspace.TenantID || migration.Direction != model.DataTransferDirectionMigrate ||
		migration.Status != model.DataTransferStatusCompleted || migration.Source == "" || migration.Message == "dry-run" {
		return RollbackResult{}, storecontract.ErrInvalidInput
	}
	if migration.Target != workspace.StorageBackendID {
		return RollbackResult{}, storecontract.ErrConflict
	}
	if err := requireCopiedObjectCoverage(ctx, tx, workspace.ID, migration.ID); err != nil {
		return RollbackResult{}, err
	}
	if err := requireNoActiveWorkspaceTransfers(ctx, tx, workspace.ID, migration.ID); err != nil {
		return RollbackResult{}, err
	}
	updated, err := swapDataWorkspaceBackend(ctx, tx, workspace, migration.Source)
	if err != nil {
		return RollbackResult{}, err
	}
	now := time.Now().UTC()
	rollback, err := Insert(ctx, tx, workspace.TenantID, model.DataTransfer{
		WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate, Status: model.DataTransferStatusCompleted,
		Source: migration.Target, Target: migration.Source, Message: "rollback of " + migration.ID, Manifest: migration.Manifest,
		BytesTotal: migration.BytesTotal, BytesDone: migration.BytesTotal, FilesTotal: migration.FilesTotal, FilesDone: migration.FilesTotal,
		StartedAt: &now, FinishedAt: &now,
	})
	if err != nil {
		return RollbackResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return RollbackResult{}, mapDBErr(err)
	}
	return RollbackResult{Workspace: updated, Transfer: rollback}, nil
}

// A snapshot created after cutover may reference an object that was never
// copied from the source. Reusing previously copied objects is safe. Compare
// object identities instead of timestamps, which may be supplied by clients.
func requireCopiedObjectCoverage(ctx context.Context, tx *sql.Tx, workspaceID, migrationID string) error {
	var missing bool
	err := tx.QueryRowContext(ctx, `
WITH live AS (
    SELECT e FROM fugue_data_snapshots s CROSS JOIN LATERAL jsonb_array_elements(s.manifest_json->'entries') e
    WHERE s.workspace_id=$1 AND s.deleted_at IS NULL
), copied AS (
    SELECT e FROM fugue_data_transfers t CROSS JOIN LATERAL jsonb_array_elements(t.manifest_json->'entries') e
    WHERE t.id=$2
)
SELECT EXISTS (
    SELECT e->>'sha256', e->>'object_key', e->>'size' FROM live WHERE e->>'kind'='file'
    EXCEPT
    SELECT e->>'sha256', e->>'object_key', e->>'size' FROM copied WHERE e->>'kind'='file'
)`, workspaceID, migrationID).Scan(&missing)
	if err != nil {
		return mapDBErr(err)
	}
	if missing {
		return storecontract.ErrConflict
	}
	return nil
}

func requireNoActiveWorkspaceTransfers(ctx context.Context, tx *sql.Tx, workspaceID, migrationID string) error {
	var occupied bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
SELECT 1 FROM fugue_data_transfers WHERE workspace_id=$1 AND id<>$2 AND status IN ('planned','running')
)`, workspaceID, migrationID).Scan(&occupied)
	if err != nil {
		return mapDBErr(err)
	}
	if occupied {
		return storecontract.ErrConflict
	}
	return nil
}

// ResolveEmptyWorkspaceBackend permits configuration of an empty workspace.
// Existing data and active transfers require the migration transaction. The
// caller holds the same reference fence used by snapshot and transfer inserts.
func ResolveEmptyWorkspaceBackend(ctx context.Context, db Queryer, workspace model.DataWorkspace, requested string) (string, error) {
	if requested == workspace.StorageBackendID {
		return requested, nil
	}
	var canonical string
	var occupied bool
	err := db.QueryRowContext(ctx, `
SELECT id, EXISTS (
    SELECT 1 FROM fugue_data_snapshots WHERE workspace_id=$1 AND deleted_at IS NULL AND file_count>0
    UNION ALL
    SELECT 1 FROM fugue_data_transfers WHERE workspace_id=$1 AND status IN ('planned','running')
)
FROM fugue_data_backends
WHERE (id=$2 OR name=$2 OR slug=$3) AND (tenant_id IS NULL OR tenant_id=$4)
ORDER BY (id=$2) DESC,id LIMIT 1`, workspace.ID, requested, model.Slugify(requested), workspace.TenantID).Scan(&canonical, &occupied)
	if err != nil {
		return "", mapDBErr(err)
	}
	if canonical != workspace.StorageBackendID && occupied {
		return "", storecontract.ErrConflict
	}
	return canonical, nil
}

func swapDataWorkspaceBackend(ctx context.Context, tx *sql.Tx, workspace model.DataWorkspace, targetID string) (model.DataWorkspace, error) {
	var current string
	err := tx.QueryRowContext(ctx, `SELECT storage_backend_id FROM fugue_data_workspaces WHERE id=$1 AND COALESCE(tenant_id,'')=$2 FOR UPDATE`, workspace.ID, workspace.TenantID).Scan(&current)
	if err != nil {
		return model.DataWorkspace{}, mapDBErr(err)
	}
	if current != workspace.StorageBackendID {
		return model.DataWorkspace{}, storecontract.ErrConflict
	}
	updated, err := ScanWorkspace(tx.QueryRowContext(ctx, `
UPDATE fugue_data_workspaces w SET storage_backend_id=b.id, updated_at=$4
FROM (SELECT id FROM fugue_data_backends WHERE id=$3 AND (tenant_id IS NULL OR tenant_id=$2) FOR KEY SHARE) b
WHERE w.id=$1
RETURNING w.id, COALESCE(w.tenant_id,''), w.project_id, w.name, w.slug, w.default_region, w.storage_backend_id, w.quota_bytes, w.used_bytes, w.assets_json, w.created_at, w.updated_at
`, workspace.ID, workspace.TenantID, targetID, time.Now().UTC()))
	return updated, mapDBErr(err)
}
