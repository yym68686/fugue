package store

import (
	"errors"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestWorkspaceUploadOriginUpdateIsAtomic(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "workspace-origin")
	ws, err := s.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "workspace-origin"})
	mustNoErr(t, err)
	transfer, err := s.CreateDataTransfer(model.DataTransfer{
		WorkspaceID: ws.ID, Direction: model.DataTransferDirectionUpload,
		Status: model.DataTransferStatusPlanned, Source: "cli", Target: "fixture-store",
	})
	mustNoErr(t, err)
	const object, upload = "blobs/fixture", "fixture-upload"
	plan := transfer
	plan.PlanBlobs = []model.DataTransferPlanBlob{{ObjectKey: object, UploadMode: model.DataBlobUploadModeMultipart, UploadID: upload}}
	origin := DataMultipartUploadOrigin{ObjectKey: object, UploadID: upload, PlacementSHA256: strings.Repeat("a", 64)}
	unrelated := origin
	unrelated.UploadID = "not-in-plan"
	if _, err := s.UpdateDataTransferUploadOrigins(plan, []DataMultipartUploadOrigin{origin, unrelated}); !errors.Is(err, ErrConflict) {
		t.Fatalf("invalid batch: %v", err)
	}
	assertUnchanged := func(want model.DataTransfer, expectedCount int) {
		t.Helper()
		got, err := s.GetDataTransfer(want.ID)
		testkit.Requiref(t, !(err != nil || !got.UpdatedAt.Equal(want.UpdatedAt) || got.Message != want.Message || len(got.PlanBlobs) != len(want.PlanBlobs)), "rejected update changed the plan: %v", err)
		var count int
		if err := s.db.QueryRowContext(t.Context(), `SELECT count(*) FROM fugue_workspace_upload_origin.uploads WHERE transfer_id=$1`, want.ID).Scan(&count); err != nil || count != expectedCount {
			t.Fatalf("ledger rows = %d, want %d: %v", count, expectedCount, err)
		}
	}
	assertUnchanged(transfer, 0)
	committed, err := s.UpdateDataTransferUploadOrigins(plan, []DataMultipartUploadOrigin{origin})
	mustNoErr(t, err)
	if _, err := s.UpdateDataTransferUploadOrigins(plan, []DataMultipartUploadOrigin{origin}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale plan was not fenced: %v", err)
	}
	conflicting := origin
	conflicting.PlacementSHA256 = strings.Repeat("b", 64)
	changed := committed
	changed.Message = "must roll back"
	if _, err := s.UpdateDataTransferUploadOrigins(changed, []DataMultipartUploadOrigin{conflicting}); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed origin was not fenced: %v", err)
	}
	assertUnchanged(committed, 1)
	var placement string
	if err := s.db.QueryRowContext(t.Context(), `SELECT placement_sha256 FROM fugue_workspace_upload_origin.uploads WHERE transfer_id=$1`, committed.ID).Scan(&placement); err != nil || placement != origin.PlacementSHA256 {
		t.Fatalf("committed origin changed: %v", err)
	}
}
