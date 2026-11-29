package api

import (
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
)

type BackupInventoryConfig = inventoryscan.Config

func BackupInventoryConfigFromEnv() BackupInventoryConfig { return inventoryscan.ConfigFromEnv() }

func backupRepositoryPrefix(artifact model.BackupArtifact, backend model.DataBackend) string {
	return inventoryscan.RepositoryPrefix(artifact, backend)
}
