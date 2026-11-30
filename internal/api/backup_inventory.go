package api

import (
	"context"
	"crypto/sha256"

	"fugue/internal/backupinventory"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/store"
)

type BackupInventoryConfig = inventoryscan.Config

func BackupInventoryConfigFromEnv() BackupInventoryConfig { return inventoryscan.ConfigFromEnv() }

func (s *Server) StartBackgroundBackupInventory(ctx context.Context) {
	s.backupInventory.Run(ctx, func(err error) {
		if s.log != nil {
			s.log.Printf("backup inventory checkpoint refresh failed: %v", err)
		}
	})
}

func newBackupInventory(db *store.Store, cfg BackupInventoryConfig) *inventoryscan.Service {
	return backupinventory.New(backupInventoryStore{
		db: db, checkpoints: db.BackupInventoryCheckpointWriter(),
	}, cfg, backupFailedRunGCGrace)
}

// backupInventoryStore adapts the compatibility API reader and writer fence.
// The standalone worker links its own scoped store, not this adapter.
type backupInventoryStore struct {
	db          *store.Store
	checkpoints store.BackupInventoryCheckpoints
}

func (s backupInventoryStore) Backends() ([]model.BackupBackend, error) {
	return s.db.ListBackupBackends("", true)
}

func (s backupInventoryStore) BackendForInventory(id string) (model.BackupBackend, error) {
	return s.db.GetBackupBackendForUse(id, "", true)
}

func (s backupInventoryStore) Artifacts() ([]model.BackupArtifact, error) {
	records, err := s.db.ListBackupUsageArtifacts("", true)
	if err != nil {
		return nil, err
	}
	artifacts := make([]model.BackupArtifact, len(records))
	for i, record := range records {
		artifacts[i] = record.Artifact
	}
	return artifacts, nil
}

func (s backupInventoryStore) ReadPages(ctx context.Context, key [sha256.Size]byte) (inventoryscan.Pages, []byte, error) {
	pages, raw, err := s.checkpoints.Read(ctx, key)
	return inventoryscan.Pages{Metadata: pages.Metadata, Pages: pages.Pages}, raw, err
}

func (s backupInventoryStore) UpdatePages(ctx context.Context, key [sha256.Size]byte, update func(inventoryscan.Pages, []byte) (inventoryscan.Pages, error), legacy func([]byte) ([]byte, error)) (bool, error) {
	return s.checkpoints.Update(ctx, key, func(pages store.ObservationPages, raw []byte) (store.ObservationPages, error) {
		result, err := update(inventoryscan.Pages{Metadata: pages.Metadata, Pages: pages.Pages}, raw)
		return store.ObservationPages{Metadata: result.Metadata, Pages: result.Pages}, err
	}, legacy)
}

func backupRepositoryPrefix(artifact model.BackupArtifact, backend model.DataBackend) string {
	return inventoryscan.RepositoryPrefix(artifact, backend)
}
