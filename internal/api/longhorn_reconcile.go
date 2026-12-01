package api

import "fugue/internal/backupworker"

func (s *Server) longhornRecovery(db backupworker.LonghornRecoveryStore) backupworker.LonghornRecovery {
	return backupworker.LonghornRecovery{
		Store: db, OpenClient: s.openBackupLonghornRecoveryClient,
		Enabled: longhornBackupEnabled(), Namespace: getenv(longhornBackupNamespaceEnv),
	}
}
