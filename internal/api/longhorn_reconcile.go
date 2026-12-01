package api

import (
	"context"

	"fugue/internal/backupworker"
)

func (s *Server) reconcileCompletedLonghornBackups(ctx context.Context, execute bool) (map[string]any, error) {
	return (backupworker.LonghornRecovery{
		Store: s.store, OpenClient: s.openBackupLonghornRecoveryClient,
		Enabled: longhornBackupEnabled(), Namespace: getenv(longhornBackupNamespaceEnv),
	}).Reconcile(ctx, execute)
}
