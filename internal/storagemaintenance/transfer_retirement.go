package storagemaintenance

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store/contract"
)

type IdleTransferStore interface {
	ListIdleDataTransferIDs(context.Context, time.Time, time.Time) ([]string, error)
	GetDataTransfer(string) (model.DataTransfer, error)
	UpdateDataTransfer(model.DataTransfer) (model.DataTransfer, error)
	GetDataWorkspace(string, string, bool) (model.DataWorkspace, error)
	GetDataBackendForUse(string, string, bool) (model.DataBackend, error)
	ClearIdleDataTransferPlan(string, time.Time) error
}

func RetireIdleDataTransfers(ctx context.Context, db IdleTransferStore, execute bool) (map[string]any, error) {
	now := time.Now().UTC()
	ids, err := db.ListIdleDataTransferIDs(ctx, now.Add(-30*24*time.Hour), now)
	result := map[string]any{"transfer_ids": ids, "idle_days": 30, "preview": !execute, "retired": 0}
	if err != nil || !execute {
		return result, err
	}
	retired := 0
	for _, id := range ids {
		t, err := db.GetDataTransfer(id)
		if err != nil {
			return result, err
		}
		if t.Status != model.DataTransferStatusCanceled {
			if !t.UpdatedAt.Before(now.Add(-30*24*time.Hour)) || (t.ExpiresAt != nil && !t.ExpiresAt.Before(now)) {
				continue
			}
			t.Status = model.DataTransferStatusCanceled
			t.ErrorCode = "idle_retired"
			t.ErrorMessage = "retired after 30 days without activity; authorization expiry alone does not expire a task"
			t.FinishedAt = &now
			t, err = db.UpdateDataTransfer(t)
			if errors.Is(err, contract.ErrConflict) {
				continue
			}
			if err != nil {
				return result, err
			}
		}
		if len(t.PlanBlobs) > 0 {
			w, err := db.GetDataWorkspace(t.WorkspaceID, "", true)
			if err != nil {
				return result, err
			}
			b, err := db.GetDataBackendForUse(w.StorageBackendID, "", true)
			if err != nil {
				return result, err
			}
			if objectstorage.SupportsDirectStorage(b) {
				objects, err := objectstorage.NewS3Backend(b)
				if err != nil {
					return result, err
				}
				for _, blob := range t.PlanBlobs {
					if blob.UploadID != "" {
						if err := objects.AbortMultipartUpload(ctx, blob.ObjectKey, blob.UploadID); err != nil {
							return result, err
						}
					}
				}
			}
			if err = db.ClearIdleDataTransferPlan(t.ID, t.UpdatedAt); err != nil {
				return result, err
			}
		}
		retired++
	}
	result["retired"] = retired
	return result, nil
}
