package store

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestIsolatedBackupDrillPostgres(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Recovery")
	project := mustCreateProject(t, s, tenant.ID, "source", "")
	backend := adoptionTestBackend(t, s)
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "source", "", model.AppSpec{Image: "ghcr.io/example/app:latest", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1}))(t)
	target := model.BackupTarget{Type: model.BackupTargetPersistentStorage, TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Name: app.Name, RuntimeID: app.Spec.RuntimeID, SourceID: "volume", SourceRevision: "one", Engine: model.BackupEngineLonghornSnapshot, RemoteSnapshotRequired: true, ProtectionRequirement: model.BackupOnlineSnapshot}
	p := testkit.Must(s.UpsertBackupPolicy(model.BackupPolicy{Name: "storage", TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, BackendID: backend.ID, Enabled: true, Target: target, Engine: target.Engine, Retention: model.BackupRetentionPolicy{Mode: "days", RetainDays: 7, ProtectLatest: 1}}))(t)
	if p.RetainCount != 0 || p.Retention.Mode != "days" || p.Target.SourceRevision != "one" {
		t.Fatalf("policy changed after save: %+v", p)
	}
	input := model.BackupRun{Target: p.Target, PolicyID: p.ID, RequestedByID: "tester", RequestedByType: "user", RequestKey: "manual", RequestHash: "one"}
	run := testkit.Must(s.CreateBackupRun(input))(t)
	duplicate := testkit.Must(s.CreateBackupRun(input))(t)
	if duplicate.ID != run.ID {
		t.Fatal("manual retry created more work")
	}
	input.RequestHash = "two"
	if _, err := s.CreateBackupRun(input); !errors.Is(err, ErrConflict) {
		t.Fatal("conflicting key accepted", err)
	}
	// Re-enabling the same policy and backend must not authorize an old
	// pending request or allow the queue to substitute today's target.
	testkit.Must(s.SetBackupPolicyEnabled(p.ID, tenant.ID, false, false, "paused"))(t)
	if _, err := s.UpsertBackupPolicy(p); !errors.Is(err, ErrConflict) {
		t.Fatal("stale settings re-enabled the paused policy", err)
	}
	if paused := testkit.Must(s.GetBackupPolicy(p.ID, tenant.ID, false))(t); paused.Enabled {
		t.Fatal("concurrent edit overrode an operator pause")
	}
	updated := testkit.Must(s.SetBackupPolicyEnabled(p.ID, tenant.ID, false, true, ""))(t)
	if updated.Target.PolicyRevision == "" || updated.Target.PolicyRevision == p.Target.PolicyRevision || updated.AuthorizesRun(run) {
		t.Fatal("revoked protection revision remained valid")
	}
	stale := input
	stale.RequestKey, stale.RequestHash = "", ""
	if _, err := s.CreateBackupRun(stale); !errors.Is(err, ErrConflict) {
		t.Fatal("stale manual backup was upgraded", err)
	}
	now := time.Now().UTC()
	stamp := now.Format(time.RFC3339Nano)
	a := testkit.Must(s.CreateBackupArtifact(model.BackupArtifact{
		TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Target: p.Target, RunID: run.ID, PolicyID: p.ID,
		BackendID: backend.ID, Kind: model.BackupArtifactKindLonghornSnapshot, ManifestObjectKey: "safe/manifest.json", LogicalBytes: 18 << 30, Billable: true,
		Manifest: model.BackupManifest{Metadata: map[string]string{"manifest_version": "2", "repository_verification": "config_verified", "source_scope": "service_volume", "recovery_point_at": stamp, "remote_verified_at": stamp,
			"config_sha256": strings.Repeat("a", 64), "longhorn_backup_url": "s3://isolated@auto/drill?backup=b&volume=v", "uploaded_bytes": "0"}},
	}))(t)
	if a.UploadedBytes == nil || *a.UploadedBytes != 0 || !backuprestore.Eligible(a, app) {
		t.Fatalf("unreadable proof: %+v", a)
	}
	wrong := a
	wrong.Manifest.ArtifactID = "other"
	if backuprestore.Eligible(wrong, app) {
		t.Fatal("recovery accepted a manifest for a different artifact")
	}
	for i := 0; i < 12; i++ {
		other := model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID}
		testkit.Must(s.CreateBackupArtifact(model.BackupArtifact{TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Target: other,
			BackendID: backend.ID, Kind: model.BackupArtifactKindFileArchive, SizeBytes: 7, Billable: true}))(t)
	}
	history := testkit.Must(s.AppBackupEvidence(t.Context(), app, []model.BackupPolicy{p, {Target: model.BackupTarget{Type: model.BackupTargetAppDatabase}}}))(t)
	if h := history[p.ID]; h.RecoveryArtifactID != a.ID || h.MeteringScope != "shared_repository" || h.BillableBytes != 0 || h.RecoveryUploadedBytes != "0" || h.RecoveryLogicalBytes != "19327352832" ||
		history[model.BackupTargetAppDatabase].BillableBytes != 84 {
		t.Fatalf("truncated history or invalid billing: %+v", history)
	}
	makePlan := func(when time.Time) model.BackupRestorePlan {
		plan := model.BackupRestorePlan{ArtifactID: a.ID, Target: a.Target, AppID: app.ID, TenantID: tenant.ID, ProjectID: project.ID, Mode: "clone", CreatedByID: "tester", CreatedByType: "user"}
		backuprestore.Preview(&plan, a, app, 24<<30, when)
		return testkit.Must(s.CreateBackupRestorePlan(plan))(t)
	}
	submit := func(plan model.BackupRestorePlan, key string, budget int64) (model.BackupRestoreRun, error) {
		return s.CreateBackupRestoreRun(model.BackupRestoreRun{ExecutionVersion: 2, PlanID: plan.ID, Mode: "clone", RequestedByID: "tester", RequestedByType: "user", PlanDigest: plan.PlanDigest, RequestKey: key, BudgetBytes: budget})
	}
	if _, err := submit(makePlan(now.Add(-time.Hour)), "expired", 24<<30); !errors.Is(err, ErrRestorePlanStale) {
		t.Fatalf("expired preview: %v", err)
	}
	plan := makePlan(now)
	if c, err := s.ClaimBackupDrill(t.Context(), true); c != nil || err != nil {
		t.Fatalf("preview ran: %+v %v", c, err)
	}
	if _, err := submit(plan, "too-big", 15<<30); !errors.Is(err, ErrRestoreOverlapCapacity) {
		t.Fatalf("budget: %v", err)
	}
	runs := make([]model.BackupRestoreRun, 8)
	errs := make([]error, len(runs))
	var wg sync.WaitGroup
	for i := range runs {
		wg.Add(1)
		go func() { defer wg.Done(); runs[i], errs[i] = submit(plan, "retry", 24<<30) }()
	}
	wg.Wait()
	for i, r := range runs {
		if errs[i] != nil || r.ID == "" || r.ID != runs[0].ID {
			t.Fatalf("duplicate submission %d: %+v %v", i, r, errs[i])
		}
	}
	if _, err := submit(makePlan(now), "second", 24<<30); !errors.Is(err, ErrRestoreOverlapCapacity) {
		t.Fatal("concurrent budget not reserved", err)
	}
	if _, err := s.MarkBackupArtifactDeleted(a.ID, tenant.ID, false); !errors.Is(err, ErrConflict) {
		t.Fatal("active drill did not pin artifact", err)
	}
	if _, err := s.GetBackupRestoreRun(runs[0].ID, "other", false); !errors.Is(err, ErrNotFound) {
		t.Fatal("cross-tenant read", err)
	}
	c := testkit.Must(s.ClaimBackupDrill(t.Context(), true))(t)
	if c == nil || c.Run.Stage != "verify_remote" {
		t.Fatal("no executable claim")
	}
	if got := testkit.Must(s.ClaimBackupDrill(t.Context(), true))(t); got != nil {
		t.Fatal("two live claims")
	}
	mustNoErr(t, s.RenewBackupDrill(t.Context(), c))
	if _, err := s.db.Exec("UPDATE fugue_backup_restore_runs SET lease_until=now()-interval '1 minute' WHERE id=$1", c.Run.ID); err != nil {
		t.Fatal(err)
	}
	replacement := testkit.Must(s.ClaimBackupDrill(t.Context(), false))(t)
	if replacement == nil || replacement.Token == c.Token {
		t.Fatal("lost lease not reconciled")
	}
	if err := s.SaveBackupDrill(t.Context(), c); !errors.Is(err, ErrConflict) {
		t.Fatal("stale claim published", err)
	}
	replacement.Fail("restore_verification_failed", now)
	mustNoErr(t, s.SaveBackupDrill(t.Context(), replacement))
	if _, err := submit(makePlan(now), "second", 24<<30); !errors.Is(err, ErrRestoreOverlapCapacity) {
		t.Fatal("cleanup released budget early", err)
	}
	cleanup := testkit.Must(s.ClaimBackupDrill(t.Context(), true))(t)
	if cleanup.Run.Stage != "cleanup" {
		t.Fatal("cleanup receipt missing")
	}
	cleanup.Run.Status = "failed"
	cleanup.Run.Stage = "finished"
	cleanup.Run.FinishedAt = &now
	mustNoErr(t, s.SaveBackupDrill(t.Context(), cleanup))
	if _, err := submit(makePlan(now), "second", 24<<30); err != nil {
		t.Fatal("verified cleanup did not release budget", err)
	}
}

func TestRetentionBoundaryAndLegacy(t *testing.T) {
	now := time.Now().UTC()
	p := model.BackupPolicy{Retention: model.BackupRetentionPolicy{Mode: "days", RetainDays: 7, ProtectLatest: 1}}
	for i := 0; i < 7; i++ {
		if retentionExpired(p, i, now.Add(-time.Duration(2+24*i)*time.Hour), now) {
			t.Fatalf("early expiry at rank %d", i)
		}
	}
	boundary := now.Add(-7 * 24 * time.Hour)
	if retentionExpired(p, 7, boundary, now) || !retentionExpired(p, 7, boundary.Add(-time.Second), now) || retentionExpired(p, 0, boundary.Add(-time.Second), now) {
		t.Fatal("age boundary or latest protection changed")
	}
	p.Retention.Mode = ""
	p.RetainCount = 3
	if !retentionExpired(p, 3, now.Add(-74*time.Hour), now) {
		t.Fatal("legacy retention changed")
	}
}
