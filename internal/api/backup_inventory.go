package api

import (
	"context"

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
	return backupinventory.New(db, cfg, backupFailedRunGCGrace)
}

func backupRepositoryPrefix(artifact model.BackupArtifact, backend model.DataBackend) string {
	return inventoryscan.RepositoryPrefix(artifact, backend)
}
