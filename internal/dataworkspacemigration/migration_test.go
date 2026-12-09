package dataworkspacemigration

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
	"fugue/internal/testkit"
)

type migrationRepository struct {
	transfer model.DataTransfer
	cutover  bool
	ids      []string
}

func (r *migrationRepository) GetDataBackendForUse(id, _ string, _ bool) (model.DataBackend, error) {
	return model.DataBackend{ID: id}, nil
}

func (r *migrationRepository) ListDataSnapshots(string, bool) ([]model.DataSnapshot, error) {
	manifest := model.DataManifest{Entries: []model.DataManifestEntry{{Kind: model.DataManifestEntryKindFile, SHA256: "abcd", Size: 5}}}
	return []model.DataSnapshot{{ID: "one", Manifest: manifest}, {ID: "two", Manifest: manifest}}, nil
}

func (r *migrationRepository) StartDataBackendMigration(transfer model.DataTransfer) (model.DataTransfer, error) {
	transfer.ID = "transfer"
	return r.UpdateDataBackendMigrationProgress(transfer)
}

func (r *migrationRepository) UpdateDataBackendMigrationProgress(transfer model.DataTransfer) (model.DataTransfer, error) {
	r.transfer = transfer
	return transfer, nil
}

func (r *migrationRepository) CompleteDataBackendMigration(_ model.DataWorkspace, transfer model.DataTransfer, cutover bool, ids []string) (model.DataTransfer, error) {
	r.cutover, r.ids = cutover, ids
	r.transfer = transfer
	return transfer, nil
}

func (*migrationRepository) RollbackDataBackendMigration(model.DataWorkspace, string) (model.DataWorkspace, model.DataTransfer, error) {
	panic("unexpected rollback")
}

type migrationObjects struct {
	data string
	puts int
}

func (o *migrationObjects) Head(ctx context.Context, _ string) (int64, bool, error) {
	return int64(len(o.data)), o.data != "", ctx.Err()
}

func (o *migrationObjects) Get(context.Context, string) (io.ReadCloser, int64, error) {
	return io.NopCloser(strings.NewReader(o.data)), int64(len(o.data)), nil
}

func (o *migrationObjects) Put(_ context.Context, _ string, body io.Reader, _ int64) error {
	o.puts++
	value, err := io.ReadAll(body)
	o.data = string(value)
	return err
}

func TestMigrationCopiesSharedBlobOnceAndCommitsSnapshotCoverage(t *testing.T) {
	r := &migrationRepository{}
	src, dst := &migrationObjects{data: "hello"}, &migrationObjects{}
	s := Service{Repository: r, Open: func(backend model.DataBackend) (Objects, error) {
		if backend.ID == "source" {
			return src, nil
		}
		return dst, nil
	}}
	workspace := model.DataWorkspace{ID: "workspace", StorageBackendID: "source"}
	transfer, err := s.Migrate(t.Context(), workspace, "target", true, true)
	testkit.Requiref(t, !(err != nil || transfer.Status != model.DataTransferStatusCompleted || transfer.Message != "dry-run" || dst.puts != 0 || r.cutover), "dry-run changed state: %+v %v", transfer, err)
	transfer, err = s.Migrate(t.Context(), workspace, "target", false, true)
	testkit.Requiref(t, !(err != nil || transfer.Status != model.DataTransferStatusCompleted || transfer.FilesDone != 1 || transfer.BytesDone != 5 || dst.data != "hello" || dst.puts != 1 || !r.cutover || strings.Join(r.ids, ",") != "one,two"), "copy or snapshot coverage differs: %+v %v", transfer, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r.cutover = false
	_, err = s.Migrate(ctx, workspace, "target", false, true)
	testkit.Requiref(t, !(!errors.Is(err, context.Canceled) || r.transfer.Status != model.DataTransferStatusFailed || r.cutover), "canceled copy did not fail closed: %+v %v", r.transfer, err)
}

func TestMigrationKeepsDistinctHistoricalKeysAndRejectsConflictingObjects(t *testing.T) {
	first := model.DataManifestEntry{Kind: model.DataManifestEntryKindFile, SHA256: "abcd", Size: 5}
	alias := first
	alias.ObjectKey = "historical/alias"
	snapshots := []model.DataSnapshot{{Manifest: model.DataManifest{Entries: []model.DataManifestEntry{first, alias, first}}}}
	manifest, err := uniqueFiles(snapshots)
	testkit.Requiref(t, !(err != nil || manifest.FileCount != 2 || manifest.TotalBytes != 10), "historical keys were merged: %+v, %v", manifest, err)
	conflicting := alias
	conflicting.SHA256 = "dcba"
	snapshots[0].Manifest.Entries = append(snapshots[0].Manifest.Entries, conflicting)
	if _, err := uniqueFiles(snapshots); !errors.Is(err, storecontract.ErrConflict) {
		t.Fatalf("migration accepted two contents for the same target key: %v", err)
	}
}
