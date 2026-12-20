package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestServiceBackupRestoreProtocolIsOptInAndScoped(t *testing.T) {
	f := newBackupAuthorizationFixture(t)
	app := f.attackerApp
	_, read := mustCreateAPIKey(t, f.stateStore, app.TenantID, "viewer", []string{"app.read"})
	_, other := mustCreateAPIKey(t, f.stateStore, app.TenantID, "restorer", []string{"backup.restore"})
	_, foreign := mustCreateAPIKey(t, f.stateStore, f.victimApp.TenantID, "other", []string{"backup.restore"})
	target := model.BackupTarget{Type: model.BackupTargetPersistentStorage, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, RuntimeID: app.Spec.RuntimeID, Engine: model.BackupEngineLonghornSnapshot, ProtectionRequirement: model.BackupOnlineSnapshot, RemoteSnapshotRequired: true, SourceRevision: strings.Repeat("a", 64), SourceID: strings.Repeat("b", 64)}
	run := testkit.Must(f.stateStore.CreateBackupRun(model.BackupRun{Target: target, AppID: app.ID, ProjectID: app.ProjectID, TenantID: app.TenantID, BackendID: f.attackerBackend.ID}))(t)
	stamp := time.Now().UTC().Format(time.RFC3339Nano)
	a := testkit.Must(f.stateStore.CreateBackupArtifact(model.BackupArtifact{Target: target, RunID: run.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
		BackendID: f.attackerBackend.ID, Kind: model.BackupArtifactKindLonghornSnapshot, ManifestObjectKey: "private/manifest", LogicalBytes: 4096,
		Manifest: model.BackupManifest{Metadata: map[string]string{"config_sha256": strings.Repeat("e", 64), "longhorn_backup_url": "s3://private@auto/test?backup=x&volume=y", "manifest_version": "2", "repository_verification": "config_verified", "source_scope": "service_volume", "recovery_point_at": stamp, "remote_verified_at": stamp, "uploaded_bytes": "0"}}}))(t)
	status := mustJSONRequest(t, f.server, "GET", "/v1/apps/"+app.ID+"/backups/status", read, nil, 200)
	for _, s := range []string{"private/manifest", "s3://private", "execute_clone", "preview_clone", "approved_backend_id"} {
		if strings.Contains(status.Body.String(), s) {
			t.Fatalf("read-only scope received %q", s)
		}
	}
	const plans = "/v1/backups/restore-plans"
	const runs = "/v1/backups/restore-runs"
	req := map[string]any{"execution_version": 2, "artifact_id": a.ID, "app_id": app.ID, "mode": "clone"}
	mustJSONRequest(t, f.server, "POST", plans, read, req, 403)
	mustJSONRequest(t, f.server, "POST", plans, foreign, req, 404)
	t.Setenv("FUGUE_BACKUP_ISOLATED_RESTORE", "false")
	var preview struct {
		Plan model.BackupRestorePlan `json:"plan"`
	}
	mustJSONRequestDecode(t, f.server, "POST", plans, f.attackerKey, req, 201, &preview)
	if preview.Plan.Executable == nil || *preview.Plan.Executable || len(preview.Plan.Blockers) == 0 {
		t.Fatal("configured no isolated budget but preview was executable")
	}
	t.Setenv("FUGUE_BACKUP_ISOLATED_RESTORE", "true")
	t.Setenv("FUGUE_BACKUP_DRILL_BUDGET_BYTES", "8192")
	preview.Plan = model.BackupRestorePlan{}
	mustJSONRequestDecode(t, f.server, "POST", plans, f.attackerKey, req, 201, &preview)
	p := preview.Plan
	if p.ExecutionVersion != 2 || p.Executable == nil || !*p.Executable || p.ExpiresAt == nil || len(p.PlanDigest) != 64 {
		t.Fatalf("invalid preview: %+v", p)
	}
	if c, err := f.stateStore.ClaimBackupDrill(t.Context(), true); err != nil || c != nil {
		t.Fatal("preview created work", err)
	}
	submit := func(key, id, digest, mode string, expected int) model.BackupRestoreRun {
		t.Helper()
		payload := testkit.Must(json.Marshal(map[string]any{"plan_id": p.ID, "plan_digest": digest, "app_id": app.ID, "mode": mode, "execution_version": 2}))(t)
		post := httptest.NewRequest(http.MethodPost, runs, bytes.NewReader(payload))
		post.Host = "localhost"
		post.Header.Set("Content-Type", "application/json")
		post.Header.Set("Authorization", "Bearer "+key)
		if id != "" {
			post.Header.Set("Idempotency-Key", id)
		}
		rec := httptest.NewRecorder()
		f.server.Handler().ServeHTTP(rec, post)
		if rec.Code != expected {
			t.Fatalf("status %d, expected %d: %s", rec.Code, expected, rec.Body)
		}
		var result struct {
			Run model.BackupRestoreRun `json:"run"`
		}
		if expected == 202 {
			mustDecodeJSON(t, rec, &result)
		}
		return result.Run
	}
	submit(f.attackerKey, "", p.PlanDigest, "clone", 400)
	submit(other, "other", p.PlanDigest, "clone", 409)
	submit(f.attackerKey, "one", "bad", "clone", 409)
	submit(f.attackerKey, "one", p.PlanDigest, "replace", 409)
	first := submit(f.attackerKey, "one", p.PlanDigest, "clone", 202)
	replay := submit(f.attackerKey, "one", p.PlanDigest, "clone", 202)
	if first.ID == "" || first.ID != replay.ID || first.Stage != "verify_remote" || first.AppID != app.ID {
		t.Fatal("request was not idempotent", first, replay)
	}
	mustJSONRequest(t, f.server, "GET", runs+"/"+first.ID, read, nil, 403)
	mustJSONRequest(t, f.server, "GET", runs+"/"+first.ID, foreign, nil, 404)
	mustJSONRequest(t, f.server, "GET", runs+"/"+first.ID, f.attackerKey, nil, 200)
	for _, project := range []string{app.ProjectID, "unrelated-project"} {
		want := 0
		if project == app.ProjectID {
			want = 1
		}
		plans := testkit.Must(f.stateStore.ListBackupRestorePlansForProject(app.TenantID, project, false, 1))(t)
		runs := testkit.Must(f.stateStore.ListBackupRestoreRunsForProject(app.TenantID, project, false, 1))(t)
		if len(plans) != want || len(runs) != want {
			t.Fatalf("scoped history = %d plans, %d runs, expected %d each", len(plans), len(runs), want)
		}
	}
}

func TestBackupProjectScopeNeverIncludesWorkspaceResources(t *testing.T) {
	viewer := model.Principal{ProjectID: "one", TenantID: "w", Scopes: map[string]struct{}{"backup.read": {}, "backup.write": {}, "backup.restore": {}}}
	r := httptest.NewRecorder()
	if authorizeBackupWorkspace(r, viewer) || r.Code != http.StatusForbidden ||
		backupProjectVisible(viewer, "") || backupProjectVisible(viewer, "other") ||
		backupProjectFilter(viewer, "other") != viewer.ProjectID || !backupProjectVisible(viewer, "one") {
		t.Fatal("project scope escaped the project boundary")
	}
	run := visibleBackupRun(viewer, model.BackupRun{ErrorMessage: "private URI", LeaseOwner: "private owner"})
	if run.LeaseOwner != "" || strings.Contains(run.ErrorMessage, "private") {
		t.Fatal("diagnostic revealed private information")
	}
}

func TestBackupRetentionChangeRequiresExactReview(t *testing.T) {
	f := newBackupAuthorizationFixture(t)
	app := f.attackerApp
	_, viewer := mustCreateAPIKey(t, f.stateStore, app.TenantID, "read-only", []string{"backup.read"})
	_, other := mustCreateAPIKey(t, f.stateStore, f.victimApp.TenantID, "other", []string{"backup.write"})
	target := model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: app.ID, TenantID: app.TenantID, ProjectID: app.ProjectID}
	p := testkit.Must(f.stateStore.UpsertBackupPolicy(model.BackupPolicy{Name: "before-review", Target: target, AppID: app.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, BackendID: f.attackerBackend.ID, Enabled: true, Retention: model.BackupRetentionPolicy{Mode: "days", RetainDays: 7, ProtectLatest: 1}}))(t)
	clock := time.Now().UTC()
	add := func(hours time.Duration, protect bool) string {
		return testkit.Must(f.stateStore.CreateBackupArtifact(model.BackupArtifact{PolicyID: p.ID, Target: target, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, BackendID: f.attackerBackend.ID, Kind: model.BackupArtifactKindFileArchive, Status: model.BackupArtifactStatusActive, CreatedAt: clock.Add(-hours * time.Hour), Protected: protect}))(t).ID
	}
	for _, hours := range []time.Duration{2, 26, 50, 74, 98, 122, 146, 200} {
		add(hours, false)
	}
	add(102, true)
	base := "/v1/backups/policies/" + p.ID
	endpoint := base + "/retention-preview"
	change := map[string]any{"mode": "days", "retain_days": 3}
	mustJSONRequest(t, f.server, "POST", endpoint, viewer, change, 403)
	mustJSONRequest(t, f.server, "POST", endpoint, other, change, 404)
	mustJSONRequest(t, f.server, "POST", endpoint, f.attackerKey, map[string]any{"mode": "days", "retain_days": 7, "retain_count": 3}, 400)
	preview := func(want int) string {
		var review model.BackupRetentionReview
		mustJSONRequestDecode(t, f.server, "POST", endpoint, f.attackerKey, change, 200, &review)
		if review.NewlyExpiring != want || len(review.ArtifactIDs) != want || len(review.RetentionDigest) != 64 || review.PolicyID != p.ID || review.BillingEffect != "unchanged_until_verified_cleanup" {
			t.Fatalf("unexpected review %+v", review)
		}
		return review.RetentionDigest
	}
	digest := preview(4)
	body := map[string]any{"retention": change}
	mustJSONRequest(t, f.server, "PATCH", base, f.attackerKey, body, 409)
	body["retention_digest"] = digest
	add(90, false)
	mustJSONRequest(t, f.server, "PATCH", base, f.attackerKey, body, 409)
	if old := testkit.Must(f.stateStore.GetBackupPolicy(p.ID, p.TenantID, false))(t); old.Retention.RetainDays != 7 {
		t.Fatal("review updated policy")
	}
	body["retention_digest"] = preview(5)
	mustJSONRequest(t, f.server, "PATCH", base, f.attackerKey, body, 200)
	if got := testkit.Must(f.stateStore.GetBackupPolicy(p.ID, p.TenantID, false))(t); got.Retention.RetainDays != 3 || got.RetainCount != 0 {
		t.Fatal("approved retention not committed")
	}
	if ids := testkit.Must(f.stateStore.PreviewBackupRetention(p.ID))(t); len(ids) != 6 {
		t.Fatalf("cleanup preview does not match impact: %d", len(ids))
	}
}
