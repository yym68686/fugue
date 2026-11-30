package api

import (
	"context"
	"crypto/sha256"

	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/store"
)

type BackupInventoryConfig = inventoryscan.Config

func BackupInventoryConfigFromEnv() BackupInventoryConfig { return inventoryscan.ConfigFromEnv() }

type backupInventoryReadStore interface {
	ListBackupBackends(owner string, admin bool) ([]model.BackupBackend, error)
	GetBackupBackendForUse(id, owner string, admin bool) (model.BackupBackend, error)
	ReadBackupInventoryCheckpoint(context.Context, [sha256.Size]byte) (store.ObservationPages, []byte, error)
}

type backupInventoryReader struct {
	db backupInventoryReadStore
}

func newBackupInventoryReader(db backupInventoryReadStore, cfg BackupInventoryConfig) *inventoryscan.Reader {
	return inventoryscan.NewReader(backupInventoryReader{db: db}, cfg)
}

func (s backupInventoryReader) Backends() ([]model.BackupBackend, error) {
	return s.db.ListBackupBackends("", true)
}

func (s backupInventoryReader) BackendForInventory(id string) (model.BackupBackend, error) {
	return s.db.GetBackupBackendForUse(id, "", true)
}

func (s backupInventoryReader) ReadPages(ctx context.Context, key [sha256.Size]byte) (inventoryscan.Pages, []byte, error) {
	pages, raw, err := s.db.ReadBackupInventoryCheckpoint(ctx, key)
	return inventoryscan.Pages{Metadata: pages.Metadata, Pages: pages.Pages}, raw, err
}

func backupRepositoryPrefix(artifact model.BackupArtifact, backend model.DataBackend) string {
	return inventoryscan.RepositoryPrefix(artifact, backend)
}
