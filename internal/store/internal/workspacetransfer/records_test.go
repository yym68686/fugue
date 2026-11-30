package workspacetransfer

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestCompleteRejectsStaleTransferBeforeChangingWorkspace(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC().Truncate(time.Microsecond)
	workspace := model.DataWorkspace{ID: "workspace", TenantID: "tenant", StorageBackendID: "source"}
	transfer := model.DataTransfer{ID: "transfer", WorkspaceID: workspace.ID,
		Direction: model.DataTransferDirectionMigrate, Status: model.DataTransferStatusCompleted,
		Source: "source", Target: "target", UpdatedAt: now.Add(-time.Second)}
	mock.ExpectBegin()
	mock.ExpectQuery(`FROM fugue_data_transfers WHERE id = \$1 FOR UPDATE`).WithArgs(transfer.ID).
		WillReturnRows(sqlmock.NewRows([]string{"id", "tenant_id", "workspace_id", "snapshot_id", "version", "message", "direction", "status", "source", "target", "manifest_json", "plan_blobs_json", "part_size", "expires_at", "bytes_total", "bytes_done", "files_total", "files_done", "error_code", "error_message", "created_at", "updated_at", "started_at", "finished_at", "prewarm_cache_json"}).
			AddRow(transfer.ID, workspace.TenantID, workspace.ID, "", "", "", transfer.Direction, model.DataTransferStatusRunning, transfer.Source, transfer.Target, []byte(`{}`), []byte(`[]`), 0, nil, 0, 0, 0, 0, "", "", now, now, nil, nil, nil))
	mock.ExpectRollback()
	if _, err := Complete(db, workspace, transfer, true, nil); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatalf("stale transfer returned %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
