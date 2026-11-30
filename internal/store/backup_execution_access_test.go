package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/productioncontrol"
	"fugue/internal/store/internal/backupfence"

	"github.com/jackc/pgx/v5"
)

func TestPostgresBackupExecutionCredentialRequiresLiveWorkerClaim(t *testing.T) {
	clearDefaultDataBackendEnv(t)
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "backup-execution-legacy-test-key")
	s := newStoreTestDatabase(t, "")
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	if err := s.ConfigureBackupCredentials(key); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if got, err := OpenBackupExecutionWorker(ctx, s.databaseURL, key); got != nil || err == nil {
		t.Fatal("worker accepted the schema owner's database login")
	}
	script, err := os.ReadFile("../schemamigrate/backup_execution_worker.sql")
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := url.Parse(s.databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	roleName := backupExecutionWorkerRole
	role := pgx.Identifier{roleName}.Sanitize()
	if _, err := s.db.ExecContext(ctx, "CREATE ROLE "+role+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD 'disposable-testing-only'"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	})
	if _, err := s.db.ExecContext(ctx, "REVOKE CREATE ON SCHEMA public FROM PUBLIC"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, string(script)); err != nil {
		t.Fatal(err)
	}
	cleanupScript, err := os.ReadFile("../schemamigrate/backup_execution_cleanup_worker.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, string(cleanupScript)); err != nil {
		t.Fatal(err)
	}
	dsn.User = url.UserPassword(roleName, "disposable-testing-only")
	worker, err := openPostgresDatabase(dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	restricted, err := OpenBackupExecutionWorker(ctx, dsn.String(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer restricted.Close()
	if owns, err := restricted.OwnsExecution(ctx); owns || err != nil {
		t.Fatalf("worker did not start in standby: %v %v", owns, err)
	}
	if err := restricted.VerifyCleanupCapabilities(ctx); err != nil {
		t.Fatal(err)
	}
	podUID := "00000000-1111-2222-3333-444444444444"
	if _, err := restricted.RecordScan(ctx, podUID); !errors.Is(err, ErrConflict) {
		t.Fatalf("standby wrote a worker scan: %v", err)
	}
	if held, err := restricted.WithCleanup(ctx, BackupArtifactGCLock, func(context.Context) error {
		t.Error("worker reached a cleanup effect while the API owns execution")
		return nil
	}); held || err != nil {
		t.Fatalf("standby acquired the cleanup lane: %v %v", held, err)
	}
	for _, query := range []string{
		"SELECT ciphertext FROM public.fugue_backup_backend_secrets LIMIT 1",
		"UPDATE public.fugue_backup_runs SET lease_owner='foreign' WHERE false",
		"SELECT key FROM public.fugue_meta LIMIT 1",
		"SELECT fugue_backup_execution.worker_admitted_v1()",
		"SELECT spec_json FROM public.fugue_apps LIMIT 1",
		"SELECT env_json FROM public.fugue_service_bindings LIMIT 1",
	} {
		if _, err := worker.ExecContext(ctx, query); err == nil {
			t.Fatalf("worker had access beyond its granted operations: %q", query)
		}
	}
	backend, err := s.CreateBackupBackend(model.BackupBackend{
		Name: "claim-credential", Provider: model.DataBackendProviderS3, Bucket: "test-bucket",
		Endpoint: "https://backup.example.test", Credentials: model.DataBackendCredentials{AccessKeyID: "test-access", SecretAccessKey: "test-secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := s.UpsertBackupPolicy(model.BackupPolicy{
		Name: "credential-policy", BackendID: backend.ID, Enabled: true, Status: model.BackupPolicyStatusActive,
		Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.CreateBackupRun(model.BackupRun{PolicyID: policy.ID, BackendID: backend.ID, Target: policy.Target})
	if err != nil {
		t.Fatal(err)
	}
	read := func(token string) (sql.NullString, error) {
		var sealed sql.NullString
		err := worker.QueryRowContext(ctx, `SELECT sealed_credential FROM fugue_backup_execution.claim_backend_v1($1,$2)`, run.ID, token).Scan(&sealed)
		return sealed, err
	}
	const token = "claim-attempt"
	claim := func(attempt string) (model.BackupRun, error) {
		return scanBackupRun(worker.QueryRowContext(ctx, `SELECT `+backupRunReturningColumns()+` FROM fugue_backup_execution.claim_v1($1,$2)`, run.ID, attempt))
	}
	if _, err := claim(token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("worker claimed while the API owns execution: %v", err)
	}
	if _, err := s.ClaimBackupRun(run.ID, token, time.Now(), time.Minute); err != nil {
		t.Fatal(err)
	}
	heartbeat := func(attempt string) (time.Time, time.Time, error) {
		var renewed, expires time.Time
		err := worker.QueryRowContext(ctx, `SELECT heartbeat_at,locked_until FROM fugue_backup_execution.heartbeat_v1($1,$2)`, run.ID, attempt).Scan(&renewed, &expires)
		return renewed, expires, err
	}
	finish := func(attempt string) (string, error) {
		var status string
		err := worker.QueryRowContext(ctx, `SELECT status FROM fugue_backup_execution.finish_v1($1,$2,'succeeded',42,1,'','')`, run.ID, attempt).Scan(&status)
		return status, err
	}
	if _, _, err := heartbeat(token); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("worker renewed while the API owns execution: %v", err)
	}
	if _, err := finish(token); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("worker finished while the API owns execution: %v", err)
	}
	if _, err := read(token); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("API ownership exposed a worker credential: %v", err)
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, backupfence.OwnerKey); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_runs SET status='pending', lease_owner='', locked_until=NULL WHERE id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if pending, err := restricted.ListPendingCoordinatedBackupRuns(time.Now(), 5); err != nil || len(pending) != 1 || pending[0].ID != run.ID {
		t.Fatalf("worker could not discover its pending coordinated run: %v %v", pending, err)
	}
	if got, err := claim(token); err != nil || got.Status != model.BackupRunStatusRunning || got.LeaseOwner != token {
		t.Fatalf("worker could not claim pending run: status %q, %v", got.Status, err)
	}
	if owns, err := restricted.OwnsExecution(ctx); !owns || err != nil {
		t.Fatalf("worker did not observe its durable owner: %v %v", owns, err)
	}
	if _, err := restricted.RecordScan(ctx, "invalid"); !errors.Is(err, ErrConflict) {
		t.Fatalf("worker recorded a scan with an invalid Pod identity: %v", err)
	}
	scanned, err := restricted.RecordScan(ctx, podUID)
	if err != nil || scanned.IsZero() {
		t.Fatalf("worker scan did not commit: %v", err)
	}
	var storedPod string
	var storedAt time.Time
	if err := s.db.QueryRowContext(ctx, `SELECT value,updated_at FROM fugue_meta WHERE key='backup-execution/scan/v1'`).Scan(&storedPod, &storedAt); err != nil || storedPod != podUID || !storedAt.Equal(scanned) {
		t.Fatalf("durable worker scan did not match the Pod or its database timestamp: %v", err)
	}
	t.Run("read-only observation sees real Worker progress", func(t *testing.T) {
		verifyBackupExecutionObservation(t, s, restricted.RecordScan, podUID, scanned)
	})
	claimedRun, err := restricted.GetBackupRun(run.ID, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if book, err := restricted.BackupBackendForClaim(ctx, claimedRun, "", true); err != nil || book.ID != backend.ID || book.Credentials.SecretAccessKey != "test-secret" {
		t.Fatalf("worker could not open the current claim-bound envelope: %v", err)
	}
	if held, err := restricted.WithBackupExecutionAttempt(ctx, run.ID, func() {
		duplicate, duplicateErr := restricted.WithBackupExecutionAttempt(ctx, run.ID, func() { t.Error("second worker reached engine") })
		if duplicate || duplicateErr != nil {
			t.Errorf("second worker passed execution admission: %v %v", duplicate, duplicateErr)
		}
	}); !held || err != nil {
		t.Fatalf("worker could not take the execution lock: %v %v", held, err)
	}
	if _, err := claim("another-attempt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a second worker claimed a running backup: %v", err)
	}
	if _, err := read("another-attempt"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("an unrecognized attempt reached the credential: %v", err)
	}
	if _, _, err := heartbeat("another-attempt"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("an unrecognized attempt renewed a claim: %v", err)
	}
	if _, err := finish("another-attempt"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("an unrecognized attempt finished a claim: %v", err)
	}
	if renewed, expires, err := heartbeat(token); err != nil || expires.Sub(renewed) != 2*time.Minute {
		t.Fatalf("worker did not receive its renewed lease: %v %v %v", renewed, expires, err)
	}
	if sealed, err := read(token); err != nil || !sealed.Valid {
		t.Fatalf("live worker attempt did not get its credential envelope: %v", err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_backend_secrets SET worker_source_sha256='stale' WHERE backend_id=$1`, backend.ID); err != nil {
		t.Fatal(err)
	}
	if sealed, err := read(token); err != nil || sealed.Valid {
		t.Fatalf("stale envelope should be withheld: %v", err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_runs SET locked_until=NOW()-INTERVAL '1 minute' WHERE id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := read(token); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expired attempt reached the credential: %v", err)
	}
	if _, _, err := heartbeat(token); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expired attempt renewed a claim: %v", err)
	}
	if _, err := finish(token); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expired attempt finished a claim: %v", err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_runs SET lease_owner='replacement', locked_until=NOW()+INTERVAL '1 minute' WHERE id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if exists, err := restricted.BackupArtifactExistsForRun(run.ID); err != nil || exists {
		t.Fatalf("empty worker run unexpectedly had artifacts: %v %v", exists, err)
	}
	artifact := model.BackupArtifact{
		ID: model.NewID("backup_artifact"), RunID: run.ID, BackendID: backend.ID, Target: policy.Target,
		Kind: model.BackupArtifactKindControlPlanePGDump, ObjectKey: "control-plane.dump", SizeBytes: 42, LogicalBytes: 61,
	}
	if _, err := restricted.CreateBackupArtifactForRun(artifact, token); !errors.Is(err, ErrConflict) {
		t.Fatalf("prior attempt registered an artifact: %v", err)
	}
	if created, err := restricted.CreateBackupArtifactForRun(artifact, "replacement"); err != nil || created.PolicyID != policy.ID || created.Manifest.ArtifactID != artifact.ID {
		t.Fatalf("live attempt could not register its artifact: %v", err)
	}
	if _, err := restricted.CreateBackupArtifactForRun(artifact, "replacement"); !errors.Is(err, ErrConflict) {
		t.Fatalf("same artifact was recorded twice: %v", err)
	}
	if updated, err := restricted.GetBackupRun(run.ID, "", true); err != nil || updated.ArtifactCount != 1 || updated.BytesWritten != 42 || updated.LogicalBytes != 61 {
		t.Fatalf("durable artifact totals did not match one record: %v", err)
	}
	if status, err := finish("replacement"); err != nil || status != model.BackupRunStatusSucceeded {
		t.Fatalf("replacement attempt did not finish: %q %v", status, err)
	}
	if _, err := finish("replacement"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a finished attempt completed twice: %v", err)
	}
	t.Run("cleanup only uses eligible journal entries", func(t *testing.T) {
		now := time.Now().UTC()
		if _, err := restricted.BackendForArtifactCleanup(ctx, artifact); !errors.Is(err, ErrNotFound) {
			t.Fatalf("active artifact exposed cleanup credentials: %v", err)
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_backend_secrets SET worker_source_sha256=encode(sha256(convert_to(ciphertext,'UTF8')),'hex') WHERE backend_id=$1`, backend.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_artifacts SET status='expired',deleted_at=NOW()-INTERVAL '2 hours',protected=true WHERE id=$1`, artifact.ID); err != nil {
			t.Fatal(err)
		}
		if err := restricted.MarkBackupArtifactPhysicalDeleted(artifact.ID, now); !errors.Is(err, ErrConflict) {
			t.Fatalf("worker marked a protected artifact deleted: %v", err)
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_artifacts SET protected=false WHERE id=$1`, artifact.ID); err != nil {
			t.Fatal(err)
		}
		if held, err := restricted.WithCleanup(ctx, BackupArtifactGCLock, func(ctx context.Context) error {
			duplicate, duplicateErr := restricted.WithCleanup(ctx, BackupArtifactGCLock, func(context.Context) error {
				t.Error("two workers reached the same cleanup lane")
				return nil
			})
			if duplicate || duplicateErr != nil {
				t.Errorf("a worker bypassed the active cleanup lock: %v %v", duplicate, duplicateErr)
			}
			items, err := restricted.ListBackupArtifactCleanupCandidates(BackupArtifactCleanupFilter{Before: now.Add(-time.Hour), Limit: 10})
			if err != nil || len(items) != 1 || items[0].ID != artifact.ID {
				t.Fatalf("unexpected artifact cleanup candidates: %d %v", len(items), err)
			}
			resolved, err := restricted.BackendForArtifactCleanup(ctx, items[0])
			if err != nil || resolved.ID != backend.ID || resolved.Credentials.SecretAccessKey != "test-secret" {
				t.Fatalf("eligible artifact did not get its scoped backend: %v", err)
			}
			if err := restricted.RecordBackupArtifactPhysicalCleanupFailure(artifact.ID, now, "provider unavailable"); err != nil {
				return err
			}
			return restricted.MarkBackupArtifactPhysicalDeleted(artifact.ID, now)
		}); !held || err != nil {
			t.Fatalf("worker could not clean up under the lane lock: %v %v", held, err)
		}
		if _, err := restricted.BackendForArtifactCleanup(ctx, artifact); !errors.Is(err, ErrNotFound) {
			t.Fatalf("completed artifact still exposed its cleanup credentials: %v", err)
		}
		if err := restricted.MarkBackupRunObjectsCleaned(run.ID, now); !errors.Is(err, ErrConflict) {
			t.Fatalf("worker marked cleanup for a successful run with an artifact: %v", err)
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_artifacts SET status='active',deleted_at=NULL,physical_deleted_at=NULL,physical_delete_attempted_at=NULL WHERE id=$1`, artifact.ID); err != nil {
			t.Fatal(err)
		}
	})
	policy, err = s.GetBackupPolicy(policy.ID, "", true)
	if err != nil || policy.LastSuccessfulRunID != run.ID || policy.LastSuccessfulAt == nil {
		t.Fatalf("finish did not update its policy checkpoint: %v", err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_policies SET last_run_at=NOW()-INTERVAL '2 days',next_run_at=NULL WHERE id=$1`, policy.ID); err != nil {
		t.Fatal(err)
	}
	if due, err := restricted.ListDueBackupPolicies(time.Now(), 10); err != nil || len(due) != 1 || due[0].ID != policy.ID {
		t.Fatalf("worker did not repair and select its due policy: %v %v", due, err)
	}
	scheduled := model.BackupRun{PolicyID: policy.ID, Trigger: model.BackupRunTriggerScheduled, Target: policy.Target}
	job, err := restricted.CreateScheduledBackupRun(scheduled)
	if err != nil || job.Status != model.BackupRunStatusPending || job.BackendID != backend.ID {
		t.Fatalf("worker could not enqueue the due policy: %s %v", job.Status, err)
	}
	if _, err := restricted.CreateScheduledBackupRun(scheduled); !errors.Is(err, ErrConflict) {
		t.Fatalf("a second scheduler repeated the same schedule: %v", err)
	}
	if _, err := restricted.ClaimBackupRun(job.ID, "worker-failed", time.Now(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.FinishBackupRun(job.ID, "worker-failed", BackupRunFinish{Status: model.BackupRunStatusFailed}); err != nil {
		t.Fatal(err)
	}
	if unpublished, err := restricted.ListUnpublishedBackupRetries(ctx, 10); err != nil || len(unpublished) != 1 || unpublished[0].ID != job.ID {
		t.Fatalf("a replacement must discover the failure before a retry exists: %v %v", unpublished, err)
	}
	retryAt := time.Now().Add(-time.Second)
	retry := model.BackupRun{PolicyID: policy.ID, Trigger: model.BackupRunTriggerRetry, Target: policy.Target, NextRetryAt: &retryAt}
	queuedRetry, err := restricted.CreateBackupRetryRun(retry, job.ID)
	if err != nil || queuedRetry.RetryCount != 1 || queuedRetry.Attempt != 2 {
		t.Fatalf("worker could not publish a durable retry: %s %v", queuedRetry.Status, err)
	}
	if _, err := restricted.CreateBackupRetryRun(retry, job.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("a second scheduler repeated the same retry: %v", err)
	}
	if unpublished, err := restricted.ListUnpublishedBackupRetries(ctx, 10); err != nil || len(unpublished) != 0 {
		t.Fatalf("an already queued retry cannot be recovered twice: %v %v", unpublished, err)
	}
	if _, err := restricted.ClaimBackupRun(queuedRetry.ID, "retry", time.Now(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.FinishBackupRun(queuedRetry.ID, "retry", BackupRunFinish{Status: model.BackupRunStatusSucceeded}); err != nil {
		t.Fatal(err)
	}

	for _, engine := range []string{model.BackupEngineLogicalPGDump, model.BackupEngineLonghornSnapshot} {
		target := model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase, Engine: engine}
		queued, err := s.CreateBackupRun(model.BackupRun{BackendID: backend.ID, Target: target, Trigger: model.BackupRunTriggerManual})
		if err != nil {
			t.Fatal(err)
		}
		started, err := restricted.ClaimBackupRun(queued.ID, "before-restart", time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if engine == model.BackupEngineLonghornSnapshot {
			_, err := restricted.CreateBackupArtifactForRun(model.BackupArtifact{
				RunID: started.ID, Target: started.Target, BackendID: started.BackendID, Kind: model.BackupArtifactKindLonghornSnapshot,
				ManifestObjectKey: "control-plane/" + started.ID + "/manifest.json", SizeBytes: 23,
				Manifest: model.BackupManifest{Metadata: map[string]string{"longhorn_backup_url": "s3://example/longhorn-complete"}},
			}, started.LeaseOwner)
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_runs SET locked_until=NOW()-INTERVAL '1 minute' WHERE id=$1`, queued.ID); err != nil {
			t.Fatal(err)
		}
		restarted, err := OpenBackupExecutionWorker(ctx, dsn.String(), key)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { restarted.Close() })
		expired, err := restarted.ListExpiredBackupExecutions(ctx, time.Now(), time.Minute, 5)
		if err != nil || len(expired) != 1 || expired[0].ID != queued.ID {
			t.Fatalf("replacement did not discover expired %s attempt: %v %v", engine, expired, err)
		}
		if _, err := restarted.RecoverStaleBackupRun(started, time.Now(), time.Minute); !errors.Is(err, ErrConflict) {
			t.Fatalf("recovery accepted an outdated observation: %v", err)
		}
		if held, err := restricted.WithBackupExecutionAttempt(ctx, queued.ID, func() {
			if _, err := restarted.RecoverStaleBackupRun(expired[0], time.Now(), time.Minute); !errors.Is(err, ErrConflict) {
				t.Errorf("replacement recovered while the old process still had its lock: %v", err)
			}
		}); !held || err != nil {
			t.Fatalf("hold the original attempt lock: %v %v", held, err)
		}
		resumed, err := restarted.RecoverStaleBackupRun(expired[0], time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if engine == model.BackupEngineLogicalPGDump && (resumed.Status != model.BackupRunStatusFailed || resumed.ErrorCode != backupRunLostErrorCode) {
			t.Fatalf("logical dump recovery status %s error %q", resumed.Status, resumed.ErrorCode)
		}
		if engine == model.BackupEngineLonghornSnapshot && (resumed.ID != queued.ID || resumed.Status != model.BackupRunStatusPending || resumed.LeaseOwner != "" || resumed.NextRetryAt == nil) {
			t.Fatalf("Longhorn recovery did not requeue the same run: %s %s", resumed.ID, resumed.Status)
		}
		if engine == model.BackupEngineLonghornSnapshot {
			claim, err := restarted.ClaimBackupRun(queued.ID, "after-restart", time.Now(), time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			artifact, err := restarted.LonghornResultForClaim(ctx, claim)
			if err != nil || artifact.Kind != model.BackupArtifactKindLonghornSnapshot || artifact.SizeBytes != 23 || claim.ArtifactCount != 1 {
				t.Fatalf("new attempt could not reuse the completed Longhorn artifact: %v", err)
			}
			if _, err := restricted.LonghornResultForClaim(ctx, started); !errors.Is(err, ErrNotFound) {
				t.Fatalf("prior attempt used the Longhorn artifact: %v", err)
			}
		}
		restarted.Close()
	}
	tenant, err := s.CreateTenant("Backup Credential Scope")
	if err != nil {
		t.Fatal(err)
	}
	project, err := s.CreateProject(tenant.ID, "databases", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: 20}); err != nil {
		t.Fatal(err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "managed-source", "", model.AppSpec{
		Image: "ghcr.io/example/app:latest", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1,
		Env:      map[string]string{"UNRELATED_SECRET": "for-application-only"},
		Postgres: &model.AppPostgresSpec{Database: "appdb", User: "appuser", Password: "only-for-its-dump", StorageSize: "1Gi"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.GetApp(app.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("worker read an app without backup work: %v", err)
	}
	target := model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: app.ID, TenantID: tenant.ID, ProjectID: project.ID}
	for _, engine := range []string{model.BackupEngineLonghornSnapshot, model.BackupEngineLogicalPGDump} {
		target.Engine = engine
		queued, err := s.CreateBackupRun(model.BackupRun{TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Target: target,
			BackendID: backend.ID, Trigger: model.BackupRunTriggerManual})
		if err != nil {
			t.Fatal(err)
		}
		projected, err := restricted.GetApp(app.ID)
		if err != nil {
			t.Fatal(err)
		}
		postgres := OwnedManagedPostgresSpec(projected)
		if postgres == nil || postgres.Database != "appdb" || postgres.Password != "" || len(projected.Spec.Env) != 0 {
			t.Fatal("app projection did not preserve database placement without its password and application environment")
		}
		claimed, err := restricted.ClaimBackupRun(queued.ID, "app-backup", time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		wrong := claimed
		wrong.LeaseOwner = "old-attempt"
		if _, err := restricted.BackupAppPostgresPassword(ctx, wrong); !errors.Is(err, ErrNotFound) {
			t.Fatalf("old attempt could read the source password: %v", err)
		}
		password, err := restricted.BackupAppPostgresPassword(ctx, claimed)
		if engine == model.BackupEngineLonghornSnapshot && !errors.Is(err, ErrNotFound) {
			t.Fatalf("snapshot attempt could read the logical-dump password: %v", err)
		}
		if engine == model.BackupEngineLogicalPGDump && (err != nil || password != "only-for-its-dump") {
			t.Fatalf("logical dump could not obtain its own password: %v", err)
		}
		if _, err := restricted.FinishBackupRun(claimed.ID, claimed.LeaseOwner, BackupRunFinish{Status: model.BackupRunStatusSucceeded}); err != nil {
			t.Fatal(err)
		}
		if _, err := restricted.BackupAppPostgresPassword(ctx, claimed); !errors.Is(err, ErrNotFound) {
			t.Fatalf("completed attempt could still read the source password: %v", err)
		}
	}
	checkRestrictedWorkspaceBackup(t, s, restricted, backend.ID, tenant.ID, project.ID)
}

func verifyBackupExecutionObservation(t *testing.T, s *Store, recordScan func(context.Context, string) (time.Time, error), podUID string, previous time.Time) {
	t.Helper()
	ctx := t.Context()
	exec := func(query string) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	observationDDL, err := os.ReadFile("../schemamigrate/backup_execution_observation.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(observationDDL))
	p := productioncontrol.BackupExecutionObserver{Role: fmt.Sprintf("fugue_backup_obs_store_%d", os.Getpid())}
	if err := s.db.QueryRowContext(ctx, `SELECT system_identifier::text,current_database() FROM pg_control_system()`).
		Scan(&p.SystemID, &p.Database); err != nil {
		t.Fatal(err)
	}
	role := pgx.Identifier{p.Role}.Sanitize()
	exec("CREATE ROLE " + role + " LOGIN PASSWORD 'disposable-observer-test'")
	t.Cleanup(func() {
		if _, err := s.db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	})
	exec("GRANT USAGE ON SCHEMA fugue_backup_execution TO " + role +
		"; GRANT SELECT ON fugue_backup_execution.worker_observation_v1 TO " + role +
		"; GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO " + role)
	dsn, err := url.Parse(s.databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	dsn.User = url.UserPassword(p.Role, "disposable-observer-test")
	reader, err := sql.Open("pgx", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	var started time.Time
	if err := s.db.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&started); err != nil {
		t.Fatal(err)
	}
	stored, err := recordScan(ctx, podUID)
	if err != nil {
		t.Fatal(err)
	}
	observe := func() productioncontrol.BackupExecutionObservation {
		t.Helper()
		got, err := p.Observe(ctx, reader)
		if err != nil || got.ScanAt == nil || !got.ScanAt.Equal(stored) {
			t.Fatalf("real Worker scan did not match the projection: %+v (%v)", got, err)
		}
		return got
	}
	got := observe()
	if err := got.RequireWorkerProgress(podUID, started, previous); err != nil {
		t.Fatal(err)
	}
	if got.RequireWorkerProgress(podUID, started, stored) == nil {
		t.Fatal("accepted the same scan as post-baseline progress")
	}
	grant := "EXECUTE ON FUNCTION fugue_backup_execution.record_scan_v1(text)"
	worker := pgx.Identifier{backupExecutionWorkerRole}.Sanitize()
	exec("REVOKE " + grant + " FROM " + worker)
	t.Cleanup(func() {
		if _, err := s.db.Exec("GRANT " + grant + " TO " + worker); err != nil {
			t.Error(err)
		}
	})
	if observe().RequireWorkerProgress(podUID, started, previous) == nil {
		t.Fatal("accepted progress after the Worker lost its scan grant")
	}
}

func checkRestrictedWorkspaceBackup(t *testing.T, s *Store, restricted *BackupExecutionWorker, backendID, tenantID, projectID string) {
	t.Helper()
	ctx := t.Context()
	dataBackend, err := s.CreateDataBackend(model.DataBackend{TenantID: tenantID, Name: "backup-workspace-source", Provider: model.DataBackendProviderS3, Bucket: "source"})
	if err != nil {
		t.Fatal(err)
	}
	workspace, err := s.CreateDataWorkspace(model.DataWorkspace{TenantID: tenantID, ProjectID: projectID, Name: "workspace backup", StorageBackendID: dataBackend.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.GetDataWorkspace(workspace.ID, tenantID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("worker saw an unclaimed workspace: %v", err)
	}
	source, err := s.CreateDataSnapshot(model.DataSnapshot{WorkspaceID: workspace.ID, Version: "source", Manifest: model.DataManifest{Entries: []model.DataManifestEntry{
		{AssetName: "archive", RelativePath: "sample.txt", Kind: model.DataManifestEntryKindFile, SHA256: "cafebabe", Size: 12},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	target := model.BackupTarget{Type: model.BackupTargetDataWorkspace, WorkspaceID: workspace.ID, TenantID: tenantID, ProjectID: projectID}
	start := func(version string) model.BackupRun {
		t.Helper()
		run, err := s.CreateBackupRun(model.BackupRun{TenantID: tenantID, ProjectID: projectID, Target: target, BackendID: backendID,
			Trigger: model.BackupRunTriggerManual, Version: version})
		if err != nil {
			t.Fatal(err)
		}
		claimed, err := restricted.ClaimBackupRun(run.ID, "workspace-claim", time.Now(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return claimed
	}
	run := start("versioned-backup")
	projected, err := restricted.GetDataWorkspace(workspace.Name, tenantID, false)
	if err != nil || projected.ID != workspace.ID || projected.StorageBackendID != dataBackend.ID {
		t.Fatalf("active claim did not expose its workspace metadata: %v", err)
	}
	if project, err := restricted.GetProject(projectID); err != nil || project.TenantID != tenantID {
		t.Fatalf("project scope: %v", err)
	}
	if visible, err := restricted.RuntimeVisibleToTenant(model.DefaultManagedRuntimeID, tenantID, false); err != nil || !visible {
		t.Fatalf("shared runtime scope: %v", err)
	}
	if backend, err := restricted.GetBackupBackend(backendID, tenantID, false); err != nil || backend.ID != backendID || backend.Credentials.SecretAccessKey != "" {
		t.Fatalf("backend scope: %v", err)
	}
	wrong := run
	wrong.LeaseOwner = "old-workspace-claim"
	if _, err := restricted.ResolveWorkspaceSnapshot(ctx, projected, wrong); !errors.Is(err, ErrConflict) {
		t.Fatalf("previous claim could read or create a snapshot: %v", err)
	}
	if held, err := s.WithAdvisoryLock(ctx, DataReferenceLock, func() error {
		_, err := restricted.ResolveWorkspaceSnapshot(ctx, projected, run)
		if !errors.Is(err, ErrConflict) {
			t.Errorf("snapshot writer raced data-reference maintenance: %v", err)
		}
		return nil
	}); !held || err != nil {
		t.Fatalf("hold data-reference lock: %v %v", held, err)
	}
	created, err := restricted.ResolveWorkspaceSnapshot(ctx, projected, run)
	if err != nil || created.ID == source.ID || created.Version != run.Version || created.ManifestDigest != source.ManifestDigest || created.TotalBytes != 12 {
		t.Fatalf("worker failed to copy only the latest snapshot: %v", err)
	}
	if found, err := restricted.ResolveWorkspaceSnapshot(ctx, projected, run); err != nil || found.ID != created.ID {
		t.Fatalf("retry did not reuse the same workspace snapshot: %v", err)
	}
	if _, err := restricted.FinishBackupRun(run.ID, run.LeaseOwner, BackupRunFinish{Status: model.BackupRunStatusSucceeded}); err != nil {
		t.Fatal(err)
	}
	run = start("after-retirement")
	if _, err := s.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "workspace-retire", ScopeID: workspace.ID, Execute: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.ResolveWorkspaceSnapshot(ctx, projected, run); !errors.Is(err, ErrConflict) {
		t.Fatalf("snapshot was written after workspace retirement started: %v", err)
	}
}
