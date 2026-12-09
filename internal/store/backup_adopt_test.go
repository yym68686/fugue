package store

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

func adoptionTestBackend(t *testing.T, s *Store) model.BackupBackend {
	t.Helper()
	backend, err := s.CreateBackupBackend(model.BackupBackend{Name: model.NewID("test"), Provider: model.DataBackendProviderCloudflareR2, Bucket: "fixture-bucket", Endpoint: "https://example.invalid", Credentials: model.DataBackendCredentials{AccessKeyID: "test", SecretAccessKey: "test-secret"}})
	mustNoErr(t, err)
	return backend
}

func TestAdoptBackupArtifactPostgresIntegration(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL for disposable Postgres integration")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires disposable loopback fugue_test database")
	s := New(address)
	if err := s.Init(); err != nil {
		mustNoErr(t, schemamigrate.MigrateEdgeInstanceFencing(context.Background(), address))
		mustNoErr(t, s.Init())
	}
	defer s.db.Close()
	backend := adoptionTestBackend(t, s)
	defer s.db.Exec(`DELETE FROM fugue_backup_backends WHERE id=$1`, backend.ID)
	run, err := s.CreateBackupRun(model.BackupRun{BackendID: backend.ID, Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase, Engine: model.BackupEngineLonghornSnapshot}, Status: model.BackupRunStatusFailed, ErrorMessage: "artifact persistence failed"})
	mustNoErr(t, err)
	defer s.db.Exec(`DELETE FROM fugue_backup_runs WHERE id=$1`, run.ID)
	artifact := model.BackupArtifact{RunID: run.ID, BackendID: backend.ID, Target: run.Target, Kind: model.BackupArtifactKindLonghornSnapshot, Status: model.BackupArtifactStatusActive, Protected: true, LogicalBytes: 4096, SizeBytes: 1000}
	stale := run
	stale.UpdatedAt = stale.UpdatedAt.Add(-time.Second)
	if _, err := s.AdoptBackupArtifact(artifact, stale); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale run accepted: %v", err)
	}
	created, err := s.AdoptBackupArtifact(artifact, run)
	mustNoErr(t, err)
	defer s.db.Exec(`DELETE FROM fugue_backup_artifacts WHERE id=$1`, created.ID)
	testkit.Requiref(t, !(!created.Protected || created.AppID != ""), "invalid platform artifact %+v", created)
	if _, err := s.AdoptBackupArtifact(artifact, run); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate accepted: %v", err)
	}
	updated, err := s.GetBackupRun(run.ID, "", true)
	testkit.Requiref(t, !(err != nil || updated.Status != model.BackupRunStatusFailed || updated.ErrorMessage != run.ErrorMessage || updated.ArtifactCount != 1 || updated.BytesWritten != 1000 || updated.LogicalBytes != 4096), "run=%+v error=%v", updated, err)
}
