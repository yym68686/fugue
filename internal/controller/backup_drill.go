package controller

import (
	"context"
	"errors"
	"os"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/backupworker"
	"fugue/internal/model"
)

func (s *Service) startRecoveryDrills(ctx context.Context) func() {
	host := os.Getenv("FUGUE_BACKUP_DRILL_API")
	if host == "" {
		return nil
	}
	client, err := backupworker.NewDrillClient(host, os.Getenv("FUGUE_BACKUP_DRILL_CA_FILE"), os.Getenv("FUGUE_BACKUP_DRILL_TOKEN_FILE"))
	if err != nil {
		s.Logger.Print("isolated recovery client unavailable")
		return nil
	}
	env := backuprestore.Environment{Cluster: client, Namespace: os.Getenv("FUGUE_BACKUP_DRILL_NAMESPACE"), NamespaceUID: os.Getenv("FUGUE_BACKUP_DRILL_NAMESPACE_UID"), Image: os.Getenv("FUGUE_BACKUP_DRILL_IMAGE"), LonghornNamespace: "longhorn-system"}
	if !env.Valid() {
		client.CloseIdleConnections()
		s.Logger.Print("isolated recovery configuration incomplete")
		return nil
	}
	stop := s.startPeriodicReconcile(ctx, 5*time.Second, "isolated recovery", func(ctx context.Context) error {
		c, err := s.Store.ClaimBackupDrill(ctx, backuprestore.EnabledBudget() > 0)
		if err != nil || c == nil {
			return err
		}
		read := func(ctx context.Context, a model.BackupArtifact) ([]byte, error) {
			backend, err := s.Store.GetBackupBackendForUse(a.BackendID, a.TenantID, false)
			if err != nil {
				return nil, err
			}
			return backupworker.RecoveryConfig(ctx, backend, a)
		}
		guard := func(ctx context.Context) error { return s.Store.RenewBackupDrill(ctx, c) }
		err = env.Step(ctx, c, read, guard, time.Now().UTC())
		if err != nil && !errors.Is(err, backuprestore.ErrPending) {
			switch {
			case errors.Is(err, backuprestore.ErrVerification):
				c.Fail("restore_verification_failed", time.Now().UTC())
			case errors.Is(err, backuprestore.ErrOwnership):
				c.Fail("restore_identity_changed", time.Now().UTC())
			case errors.Is(err, backuprestore.ErrIsolation):
				c.Fail("restore_isolation_unavailable", time.Now().UTC())
			default:
				return err
			}
		}
		return s.Store.SaveBackupDrill(ctx, c)
	})
	return func() { stop(); client.CloseIdleConnections() }
}
