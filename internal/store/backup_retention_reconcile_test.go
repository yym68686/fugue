package store

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"os"
	"testing"
	"time"
)

func TestPeriodicRetentionPostgresIntegration(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("disposable database required")
	}
	s := New(dsn)
	mustNoErr(t, s.Init())
	defer s.db.Close()
	p, err := s.UpsertBackupPolicy(model.BackupPolicy{Name: model.NewID("policy"), Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase}, RetainCount: 2, Retention: model.BackupRetentionPolicy{RetainDays: 7, ProtectLatest: 1}})
	mustNoErr(t, err)
	ids := []string{}
	for i := 0; i < 3; i++ {
		a, err := s.CreateBackupArtifact(model.BackupArtifact{PolicyID: p.ID, Target: p.Target, Status: "active", Kind: model.BackupArtifactKindControlPlanePGDump, CreatedAt: time.Now().Add(-time.Duration(i+8) * 24 * time.Hour)})
		mustNoErr(t, err)
		ids = append(ids, a.ID)
	}
	preview, err := s.PreviewBackupRetention(p.ID)
	testkit.Requiref(t, !(err != nil || len(preview) != 2), "preview %v %v", preview, err)
	mustNoErr(t, s.ReconcileBackupRetention(p.ID))
	mustNoErr(t, s.ReconcileBackupRetention(p.ID))
	for i, id := range ids {
		a, err := s.GetBackupArtifact(id, "", true)
		mustNoErr(t, err)
		testkit.Checkf(t, (a.Status == "active") == (i == 0), "artifact %+v", a)
	}
}
