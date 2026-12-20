package store

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBackupEvidenceFollowsPolicyAndSourcePostgres(t *testing.T) {
	s, app, service, backend := newManagedPostgresBackupInterlockTestStore(t)
	input := managedPostgresInterlockBackupRun(app, service, backend, model.BackupRunTriggerManual)
	input.Target.Engine = model.BackupEngineLonghornSnapshot
	policy := testkit.Must(s.UpsertBackupPolicy(model.BackupPolicy{
		TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
		BackendID: backend.ID, Target: input.Target, Name: "physical", Enabled: true,
	}))(t)
	input.PolicyID = policy.ID
	run := testkit.Must(s.CreateBackupRun(input))(t)
	now := time.Now().UTC().Truncate(time.Second)
	point := model.BackupArtifact{
		RunID: run.ID, PolicyID: policy.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
		BackendID: backend.ID, Target: run.Target, Kind: model.BackupArtifactKindLonghornSnapshot,
		CreatedAt: now.Add(-time.Minute), Billable: true, LogicalBytes: 1 << 30,
		Manifest: model.BackupManifest{Metadata: map[string]string{
			"source_scope": "managed_postgres", "config_sha256": strings.Repeat("a", 64),
			"repository_verification": "config_verified", "recovery_point_at": now.Add(-time.Minute).Format(time.RFC3339),
			"remote_verified_at": now.Format(time.RFC3339), "uploaded_bytes": "0",
		}},
	}
	good := testkit.Must(s.CreateBackupArtifact(point))(t)
	// Newer records are billable even when they cannot prove a recovery point.
	point.CreatedAt = now
	point.Manifest.Metadata["source_scope"] = "service_volume"
	testkit.Must(s.CreateBackupArtifact(point))(t)
	delete(point.Manifest.Metadata, "source_scope")
	testkit.Must(s.CreateBackupArtifact(point))(t)
	point.Manifest.Metadata["source_scope"] = "managed_postgres"
	point.Manifest.Metadata["config_sha256"] = "incomplete"
	testkit.Must(s.CreateBackupArtifact(point))(t)
	evidence := func(owner model.App, p model.BackupPolicy) model.BackupPosture {
		t.Helper()
		rows := testkit.Must(s.AppBackupEvidence(t.Context(), owner, []model.BackupPolicy{p}))(t)
		key := p.ID
		if key == "" {
			key = p.Target.Type
		}
		h, ok := rows[key]
		if !ok {
			t.Fatalf("missing target %q", key)
		}
		return h
	}
	if h := evidence(app, policy); h.RecoveryArtifactID != good.ID || h.RecoveryUploadedBytes != "0" || h.MeteringScope != "shared_repository" {
		t.Fatalf("newer unverified records displaced the verified point: %+v", h)
	}
	for name, change := range map[string]func(*model.BackupPolicy){
		"removed":           func(p *model.BackupPolicy) { p.ID = "" },
		"different policy":  func(p *model.BackupPolicy) { p.ID = "different" },
		"different backend": func(p *model.BackupPolicy) { p.BackendID = "other" },
		"engine changed":    func(p *model.BackupPolicy) { p.Engine = model.BackupEngineLogicalPGDump },
	} {
		t.Run(name, func(t *testing.T) {
			p := policy
			change(&p)
			if h := evidence(app, p); h.RecoveryArtifactID != "" || h.RemoteVerifiedAt != nil || h.MeteringScope != "shared_repository" {
				t.Fatalf("evidence crossed policy boundaries or lost the target total: %+v", h)
			}
		})
	}
	for _, owner := range []model.App{
		{ID: app.ID, ProjectID: app.ProjectID, TenantID: "different"},
		{ID: app.ID, ProjectID: "different", TenantID: app.TenantID},
		{ID: "different", ProjectID: app.ProjectID, TenantID: app.TenantID},
	} {
		if h := evidence(owner, policy); h.RecoveryArtifactID != "" || h.MeteringScope == "shared_repository" {
			t.Fatalf("evidence escaped owner boundary: %+v", h)
		}
	}
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `UPDATE fugue_backup_artifacts
		SET status='expired' WHERE id=$1`, good.ID)))
	if h := evidence(app, policy); h.RecoveryArtifactID != "" || h.MeteringScope != "shared_repository" {
		t.Fatalf("expired point was credited or uncollected bytes disappeared: %+v", h)
	}
}
