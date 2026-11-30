package workspacetransfer

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"

	"github.com/jackc/pgx/v5/pgconn"
)

const DefaultBackendID = "data_backend_fugue_default_r2"
const defaultMultipartPartSize int64 = 64 * 1024 * 1024

type Scanner interface{ Scan(...any) error }

func NormalizeWorkspace(workspace model.DataWorkspace) model.DataWorkspace {
	workspace.Name = strings.TrimSpace(workspace.Name)
	workspace.Slug = model.SlugifyOptional(workspace.Slug)
	if workspace.Slug == "" {
		workspace.Slug = model.Slugify(workspace.Name)
	}
	workspace.ProjectID = strings.TrimSpace(workspace.ProjectID)
	workspace.DefaultRegion = strings.TrimSpace(workspace.DefaultRegion)
	workspace.StorageBackendID = strings.TrimSpace(workspace.StorageBackendID)
	if workspace.StorageBackendID == "" {
		workspace.StorageBackendID = DefaultBackendID
	}
	workspace.Assets = NormalizeAssets(workspace.Assets)
	return workspace
}

func NormalizeAssets(assets []model.DataAsset) []model.DataAsset {
	out := make([]model.DataAsset, 0, len(assets))
	seen := map[string]struct{}{}
	for _, asset := range assets {
		asset = model.NormalizeDataAsset(asset)
		if asset.Name == "" || asset.Path == "" {
			continue
		}
		if _, exists := seen[asset.Name]; exists {
			continue
		}
		seen[asset.Name] = struct{}{}
		out = append(out, asset)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func ScanWorkspace(scanner Scanner) (model.DataWorkspace, error) {
	var workspace model.DataWorkspace
	var assetsRaw []byte
	if err := scanner.Scan(&workspace.ID, &workspace.TenantID, &workspace.ProjectID, &workspace.Name, &workspace.Slug, &workspace.DefaultRegion, &workspace.StorageBackendID, &workspace.QuotaBytes, &workspace.UsedBytes, &assetsRaw, &workspace.CreatedAt, &workspace.UpdatedAt); err != nil {
		return model.DataWorkspace{}, mapDBErr(err)
	}
	assets, err := decodeJSONValue[[]model.DataAsset](assetsRaw)
	if err != nil {
		return model.DataWorkspace{}, err
	}
	workspace.Assets = assets
	return NormalizeWorkspace(workspace), nil
}

func ScanTransfer(scanner Scanner) (model.DataTransfer, error) {
	var transfer model.DataTransfer
	var manifestRaw, planBlobsRaw, cacheRaw []byte
	if err := scanner.Scan(&transfer.ID, &transfer.TenantID, &transfer.WorkspaceID, &transfer.SnapshotID, &transfer.Version, &transfer.Message, &transfer.Direction, &transfer.Status, &transfer.Source, &transfer.Target, &manifestRaw, &planBlobsRaw, &transfer.PartSize, &transfer.ExpiresAt, &transfer.BytesTotal, &transfer.BytesDone, &transfer.FilesTotal, &transfer.FilesDone, &transfer.ErrorCode, &transfer.ErrorMessage, &transfer.CreatedAt, &transfer.UpdatedAt, &transfer.StartedAt, &transfer.FinishedAt, &cacheRaw); err != nil {
		return model.DataTransfer{}, mapDBErr(err)
	}
	manifest, err := decodeJSONValue[model.DataManifest](manifestRaw)
	if err != nil {
		return model.DataTransfer{}, err
	}
	transfer.Manifest = model.NormalizeDataManifest(manifest)
	planBlobs, err := decodeJSONValue[[]model.DataTransferPlanBlob](planBlobsRaw)
	if err != nil {
		return model.DataTransfer{}, err
	}
	transfer.PlanBlobs = planBlobs
	if len(cacheRaw) > 0 {
		if err := json.Unmarshal(cacheRaw, &transfer.Cache); err != nil {
			return model.DataTransfer{}, err
		}
	}
	return transfer, nil
}

type Queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func Insert(ctx context.Context, db Queryer, tenantID string, transfer model.DataTransfer) (model.DataTransfer, error) {
	transfer.Manifest = model.NormalizeDataManifest(transfer.Manifest)
	if transfer.ID == "" {
		transfer.ID = model.NewID("data_transfer")
	}
	now := time.Now().UTC()
	if transfer.CreatedAt.IsZero() {
		transfer.CreatedAt = now
	}
	transfer.UpdatedAt = now
	if transfer.Status == "" {
		transfer.Status = model.DataTransferStatusPlanned
	}
	if strings.TrimSpace(transfer.TenantID) == "" {
		transfer.TenantID = tenantID
	}
	if transfer.PartSize == 0 {
		transfer.PartSize = defaultMultipartPartSize
	}
	manifestJSON, err := marshalJSON(transfer.Manifest)
	if err != nil {
		return model.DataTransfer{}, err
	}
	cacheJSON, err := marshalJSON(transfer.Cache)
	if err != nil {
		return model.DataTransfer{}, err
	}
	planBlobsJSON, err := marshalJSON(transfer.PlanBlobs)
	if err != nil {
		return model.DataTransfer{}, err
	}
	return ScanTransfer(db.QueryRowContext(ctx, `
INSERT INTO fugue_data_transfers (id, tenant_id, workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)
RETURNING id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json
`, transfer.ID, nullIfEmpty(transfer.TenantID), transfer.WorkspaceID, transfer.SnapshotID, transfer.Version, transfer.Message, transfer.Direction, transfer.Status, transfer.Source, transfer.Target, manifestJSON, planBlobsJSON, transfer.PartSize, transfer.ExpiresAt, transfer.BytesTotal, transfer.BytesDone, transfer.FilesTotal, transfer.FilesDone, transfer.ErrorCode, transfer.ErrorMessage, transfer.CreatedAt, transfer.UpdatedAt, transfer.StartedAt, transfer.FinishedAt, cacheJSON))
}

func Update(ctx context.Context, db Queryer, transfer model.DataTransfer) (model.DataTransfer, error) {
	expectedUpdatedAt := transfer.UpdatedAt
	transfer.UpdatedAt = time.Now().UTC()
	transfer.Manifest = model.NormalizeDataManifest(transfer.Manifest)
	manifestJSON, err := marshalJSON(transfer.Manifest)
	if err != nil {
		return model.DataTransfer{}, err
	}
	cacheJSON, err := marshalJSON(transfer.Cache)
	if err != nil {
		return model.DataTransfer{}, err
	}
	planBlobsJSON, err := marshalJSON(transfer.PlanBlobs)
	if err != nil {
		return model.DataTransfer{}, err
	}
	return finishUpdate(ctx, db, transfer.ID, db.QueryRowContext(ctx, `
UPDATE fugue_data_transfers
SET snapshot_id = $2, version = $3, message = $4, status = $5, manifest_json = $6, plan_blobs_json = $7, part_size = $8, expires_at = $9, bytes_total = $10, bytes_done = $11, files_total = $12, files_done = $13, error_code = $14, error_message = $15, updated_at = $16, started_at = $17, finished_at = $18, prewarm_cache_json=$19
WHERE id = $1 AND ($20::timestamptz='0001-01-01T00:00:00Z' OR updated_at=$20) AND (status NOT IN ('completed','failed','canceled') OR status=$5)
AND direction<>'migrate'
RETURNING id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json
`, transfer.ID, transfer.SnapshotID, transfer.Version, transfer.Message, transfer.Status, manifestJSON, planBlobsJSON, transfer.PartSize, transfer.ExpiresAt, transfer.BytesTotal, transfer.BytesDone, transfer.FilesTotal, transfer.FilesDone, transfer.ErrorCode, transfer.ErrorMessage, transfer.UpdatedAt, transfer.StartedAt, transfer.FinishedAt, cacheJSON, expectedUpdatedAt))
}

func UpdateMigration(ctx context.Context, db Queryer, transfer model.DataTransfer) (model.DataTransfer, error) {
	return finishUpdate(ctx, db, transfer.ID, db.QueryRowContext(ctx, `
UPDATE fugue_data_transfers
SET status=$4, bytes_done=$5, files_done=$6, message=$7, error_code=$8, error_message=$9, updated_at=$10, started_at=$11, finished_at=$12
WHERE id=$1 AND workspace_id=$2 AND updated_at=$3 AND direction='migrate' AND status='running'
  AND $5 BETWEEN bytes_done AND bytes_total AND $6 BETWEEN files_done AND files_total
RETURNING id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json
`, transfer.ID, transfer.WorkspaceID, transfer.UpdatedAt, transfer.Status, transfer.BytesDone, transfer.FilesDone, transfer.Message, transfer.ErrorCode, transfer.ErrorMessage, time.Now().UTC(), transfer.StartedAt, transfer.FinishedAt))
}

func CancelMigration(ctx context.Context, db Queryer, transfer model.DataTransfer) (model.DataTransfer, error) {
	return finishUpdate(ctx, db, transfer.ID, db.QueryRowContext(ctx, `
UPDATE fugue_data_transfers SET status='canceled', error_code=$4, error_message=$5, updated_at=$6, finished_at=$7
WHERE id=$1 AND workspace_id=$2 AND updated_at=$3 AND direction='migrate' AND status IN ('planned', 'running')
RETURNING id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json
`, transfer.ID, transfer.WorkspaceID, transfer.UpdatedAt, transfer.ErrorCode, transfer.ErrorMessage, time.Now().UTC(), transfer.FinishedAt))
}

func finishUpdate(ctx context.Context, db Queryer, transferID string, row Scanner) (model.DataTransfer, error) {
	updated, err := ScanTransfer(row)
	if errors.Is(err, storecontract.ErrNotFound) {
		var exists bool
		if checkErr := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_data_transfers WHERE id=$1)`, transferID).Scan(&exists); checkErr != nil {
			return model.DataTransfer{}, checkErr
		}
		if exists {
			return model.DataTransfer{}, storecontract.ErrConflict
		}
	}
	return updated, err
}

func Read(ctx context.Context, db Queryer, id string, lock bool) (model.DataTransfer, error) {
	query := `
SELECT id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json
FROM fugue_data_transfers WHERE id = $1
`
	if lock {
		query += " FOR UPDATE"
	}
	return ScanTransfer(db.QueryRowContext(ctx, query, id))
}

func mapDBErr(err error) error {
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

func marshalJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return raw, nil
}

func decodeJSONValue[T any](raw []byte) (T, error) {
	var value T
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return value, nil
	}
	if err := json.Unmarshal(raw, &value); err != nil {
		return value, fmt.Errorf("unmarshal json value: %w", err)
	}
	return value, nil
}
