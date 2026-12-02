package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/productioncontrol"
	"fugue/internal/store/backupexecutionpg"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/backupfence"
	"fugue/internal/store/internal/backuppg"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	roleName := "fugue_backup_execution_worker"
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
	t.Run("maintenance queue", func(t *testing.T) {
		checkRestrictedBackupMaintenanceQueue(t, s, restricted, worker, dsn.String(), key)
	})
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
		return backuppg.ScanRun(worker.QueryRowContext(ctx, `SELECT `+backuppg.RunColumns()+` FROM fugue_backup_execution.claim_v1($1,$2)`, run.ID, attempt))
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

func newBackupQueueObserver(t *testing.T, s *Store) (productioncontrol.BackupExecutionObserver, *sql.DB) {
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
	t.Cleanup(func() { _ = reader.Close() })
	return p, reader
}

func verifyBackupExecutionObservation(t *testing.T, s *Store, recordScan func(context.Context, string) (time.Time, error), podUID string, previous time.Time) {
	t.Helper()
	ctx := t.Context()
	p, reader := newBackupQueueObserver(t, s)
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
	worker := pgx.Identifier{"fugue_backup_execution_worker"}.Sanitize()
	if _, err := s.db.ExecContext(ctx, "REVOKE "+grant+" FROM "+worker); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.db.Exec("GRANT " + grant + " TO " + worker); err != nil {
			t.Error(err)
		}
	})
	if observe().RequireWorkerProgress(podUID, started, previous) == nil {
		t.Fatal("accepted progress after the Worker lost its scan grant")
	}
}

func checkRestrictedBackupMaintenanceQueue(t *testing.T, s *Store, worker *backupexecutionpg.BackupExecutionWorker, login *sql.DB, dsn, key string) {
	t.Helper()
	ctx := t.Context()
	script, err := os.ReadFile("../schemamigrate/backup_maintenance_worker.sql")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := s.db.ExecContext(ctx, string(script)); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				t.Fatalf("install backup maintenance SQL: %v, position=%d internal position=%d where=%q", err, pgErr.Position, pgErr.InternalPosition, pgErr.Where)
			}
			t.Fatal(err)
		}
	}
	for _, query := range []string{
		`SELECT body FROM public.fugue_storage_maintenance_jobs WHERE false`,
		`UPDATE public.fugue_storage_maintenance_jobs SET status='succeeded' WHERE false`,
		`SELECT fugue_backup_execution.maintenance_admitted_v1()`,
	} {
		if _, err := login.ExecContext(ctx, query); err == nil {
			t.Fatalf("restricted role could run %s", query)
		}
	}
	if err := worker.WithBackupMaintenanceQueue(ctx, func(backupexecutionpg.BackupMaintenanceQueue) error {
		t.Error("standby obtained its queue before transfer")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.VerifyMaintenanceCapabilities(ctx); err != nil {
		t.Fatal(err)
	}
	queued, err := s.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "backup-cleanup"})
	if err != nil {
		t.Fatal(err)
	}
	workspace, err := s.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "transfer-expiry", Execute: true})
	if err != nil {
		t.Fatal(err)
	}
	p, observer := newBackupQueueObserver(t, s)
	projection, err := os.ReadFile("../schemamigrate/backup_maintenance_observation.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, string(projection)); err != nil {
		t.Fatal(err)
	}
	observerRole := pgx.Identifier{p.Role}.Sanitize()
	execObserverGrant := func(query string) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, query+observerRole); err != nil {
			t.Fatal(err)
		}
	}
	execObserverGrant("GRANT SELECT ON fugue_backup_execution.maintenance_observation_v1 TO ")
	observeMaintenance := func(owner, executionOwner string, queued int64) productioncontrol.BackupMaintenanceObservation {
		t.Helper()
		got, err := p.ObserveMaintenance(ctx, observer)
		if err != nil || got.Owner != owner || got.ExecutionOwner != executionOwner || got.Queued != queued || !got.WorkerQueueCapable {
			t.Fatalf("backup maintenance observation did not match provider: %+v (%v)", got, err)
		}
		return got
	}
	standby := observeMaintenance("api", "api", 1)
	if standby.OwnerAt != nil || standby.Running != 0 || standby.Retrying != 0 {
		t.Fatalf("standby or workspace jobs polluted the backup projection: %+v", standby)
	}
	queueCapability := "EXECUTE ON FUNCTION fugue_backup_execution.maintenance_queue_v1()"
	workerRole := pgx.Identifier{"fugue_backup_execution_worker"}.Sanitize()
	if _, err := s.db.ExecContext(ctx, "REVOKE "+queueCapability+" FROM "+workerRole); err != nil {
		t.Fatal(err)
	}
	unprivileged, observationErr := p.ObserveMaintenance(ctx, observer)
	if _, err := s.db.ExecContext(ctx, "GRANT "+queueCapability+" TO "+workerRole); err != nil {
		t.Fatal(err)
	}
	if observationErr != nil || unprivileged.WorkerQueueCapable {
		t.Fatalf("observed stale Worker grant: %+v (%v)", unprivileged, observationErr)
	}
	execObserverGrant("GRANT SELECT (body) ON public.fugue_storage_maintenance_jobs TO ")
	if _, err := p.ObserveMaintenance(ctx, observer); err == nil {
		t.Fatal("accepted an observer that can read raw maintenance job payloads")
	}
	execObserverGrant("REVOKE SELECT (body) ON public.fugue_storage_maintenance_jobs FROM ")
	policy, err := s.UpsertBackupPolicy(model.BackupPolicy{
		Name: "maintenance-retention", Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase},
		RetainCount: 2, Retention: model.BackupRetentionPolicy{ProtectLatest: 1, RetainDays: 7},
	})
	if err != nil {
		t.Fatal(err)
	}
	artifactIDs := make([]string, 4)
	t.Cleanup(func() {
		if _, err := s.db.Exec(`DELETE FROM fugue_backup_artifacts WHERE policy_id=$1`, policy.ID); err != nil {
			t.Error(err)
		}
		if _, err := s.db.Exec(`DELETE FROM fugue_backup_policies WHERE id=$1`, policy.ID); err != nil {
			t.Error(err)
		}
	})
	for i := range artifactIDs {
		artifact, err := s.CreateBackupArtifact(model.BackupArtifact{
			PolicyID: policy.ID, Target: policy.Target, Kind: model.BackupArtifactKindControlPlanePGDump,
			Status: model.BackupArtifactStatusActive, Protected: i == 3, CreatedAt: time.Now().Add(-time.Duration(i+10) * 24 * time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		artifactIDs[i] = artifact.ID
	}
	preview, err := s.PreviewBackupRetention(policy.ID)
	if err != nil || !slices.Equal(preview, artifactIDs[1:3]) {
		t.Fatalf("legacy preview did not select the intended fixture artifacts: %v, %v", preview, err)
	}
	backend, err := s.CreateBackupBackend(model.BackupBackend{
		Name: "maintenance-recovery", Provider: model.DataBackendProviderS3, Bucket: "backups", Region: "us-east-1",
		Credentials: model.DataBackendCredentials{AccessKeyID: "fixture-access", SecretAccessKey: "fixture-secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.CreateBackupRun(model.BackupRun{BackendID: backend.ID, Target: model.BackupTarget{
		Type: model.BackupTargetControlPlaneDatabase, Engine: model.BackupEngineLonghornSnapshot,
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, query := range []string{`DELETE FROM fugue_backup_artifacts WHERE run_id=$1`, `DELETE FROM fugue_backup_runs WHERE id=$1`} {
			if _, err := s.db.Exec(query, run.ID); err != nil {
				t.Error(err)
			}
		}
	})
	if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_runs SET status='failed',finished_at=now()-interval '45 minutes',
		updated_at=now()-interval '45 minutes',error_code='fixture-error' WHERE id=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	run, err = s.GetBackupRun(run.ID, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker'),($2,'worker')`, backupfence.OwnerKey, backupfence.MaintenanceOwnerKey); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.db.Exec(`DELETE FROM fugue_meta WHERE key IN ($1,$2)`, backupfence.OwnerKey, backupfence.MaintenanceOwnerKey); err != nil {
			t.Error(err)
		}
	})
	active := observeMaintenance("worker", "worker", 1)
	if active.OwnerAt == nil {
		t.Fatal("backup maintenance transfer has no observed timestamp")
	}
	var deniedJob []byte
	if err := login.QueryRowContext(ctx, `SELECT fugue_backup_execution.maintenance_job_v1($1)`, queued.ID).Scan(&deniedJob); err != nil || len(deniedJob) != 0 {
		t.Fatalf("unpinned connection used the queue: %v", err)
	}
	var claim, scheduledMaintenance model.StorageMaintenanceJob
	if err := worker.WithBackupMaintenanceQueue(ctx, func(queue backupexecutionpg.BackupMaintenanceQueue) error {
		if err := worker.WithBackupMaintenanceQueue(ctx, func(backupexecutionpg.BackupMaintenanceQueue) error {
			t.Error("second connection acquired a concurrent pass")
			return nil
		}); err != nil {
			return err
		}
		jobs, err := queue.ListStorageMaintenanceJobs()
		if err != nil || len(jobs) != 1 || jobs[0].ID != queued.ID {
			t.Fatalf("queue should contain only the submitted backup intent: %+v, %v", jobs, err)
		}
		if _, err := queue.GetStorageMaintenanceJob(workspace.ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("queue returned a workspace job: %v", err)
		}
		if _, err := queue.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "data-gc", Execute: true}); !errors.Is(err, ErrConflict) {
			t.Fatalf("queue accepted scheduling workspace GC: %v", err)
		}
		scheduledMaintenance, err = queue.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "retention", Execute: true})
		if err != nil {
			return err
		}
		gotPreview, err := queue.PreviewBackupRetention(policy.ID)
		if err != nil || !slices.Equal(gotPreview, preview) {
			t.Fatalf("worker preview differs from legacy preview: %v, %v", gotPreview, err)
		}
		if err := queue.ReconcileEnabledBackupRetention(); err != nil {
			return err
		}
		if again, err := queue.PreviewBackupRetention(policy.ID); err != nil || !slices.Equal(again, preview) {
			t.Fatalf("unscoped retention affected a disabled policy: %v, %v", again, err)
		}
		if err := queue.ReconcileBackupRetention(policy.Name); err != nil {
			return err
		}
		if again, err := queue.PreviewBackupRetention(policy.ID); err != nil || len(again) != 0 {
			t.Fatalf("scoped retention did not settle: %v, %v", again, err)
		}
		for i, id := range artifactIDs {
			artifact, err := s.GetBackupArtifact(id, "", true)
			if err != nil || (artifact.Status == model.BackupArtifactStatusExpired) != (i == 1 || i == 2) {
				t.Fatalf("worker failed to preserve eligibility for artifact %d: %v, %v", i, artifact.Status, err)
			}
		}
		before := time.Now().Add(-2 * time.Hour)
		if _, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_artifacts SET deleted_at=$1 WHERE id IN ($2,$3)`, before, artifactIDs[1], artifactIDs[2]); err != nil {
			return err
		}
		candidates, err := s.ListBackupArtifactCleanupCandidates(BackupArtifactCleanupFilter{Before: time.Now().Add(-time.Hour), Limit: 501})
		if err != nil {
			return err
		}
		if count, err := queue.CountCleanupCandidates(time.Now()); err != nil || count != len(candidates) || count != 2 {
			t.Fatalf("worker cleanup count does not match the legacy report: %d, %v", count, err)
		}
		if err := checkBackupMaintenanceRecovery(t, queue, run); err != nil {
			return err
		}
		claim = queued
		claim.Status, claim.Attempts = "running", 1
		lease := time.Now().Add(5 * time.Minute)
		claim.RetryAt = &lease
		if err := queue.SaveStorageMaintenanceJob(claim, queued.UpdatedAt); err != nil {
			return err
		}
		if err := queue.SaveStorageMaintenanceJob(claim, queued.UpdatedAt); !errors.Is(err, ErrConflict) {
			t.Fatalf("queue accepted an old claim: %v", err)
		}
		// A healthy slow statement must leave the session holding the lease.
		// An expired concurrent Ping used to close this session before the next
		// queue operation could read or complete the claim.
		blocker, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer blocker.Rollback()
		if _, err := blocker.ExecContext(ctx, `LOCK TABLE fugue_storage_maintenance_jobs IN ACCESS EXCLUSIVE MODE`); err != nil {
			return err
		}
		unlocked := make(chan error, 1)
		time.AfterFunc(2500*time.Millisecond, func() { unlocked <- blocker.Rollback() })
		claim, err = queue.GetStorageMaintenanceJob(queued.ID)
		return errors.Join(err, <-unlocked)
	}); err != nil {
		t.Fatal(err)
	}
	if readback, err := p.ObserveMaintenance(ctx, observer); err != nil || readback.Running != 1 {
		t.Fatalf("observer did not see the live claim: %+v (%v)", readback, err)
	}
	// Simulate an abandoned pass with a lease that is now due. A replacement
	// gets a new attempt and cannot report the abandoned attempt's result.
	expired := time.Now().Add(-time.Second).UTC()
	claim.RetryAt = &expired
	if err := s.SaveStorageMaintenanceJob(claim, claim.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	replacement, err := OpenBackupExecutionWorker(ctx, dsn, key)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if err := replacement.WithBackupMaintenanceQueue(ctx, func(queue backupexecutionpg.BackupMaintenanceQueue) error {
		job, err := queue.GetStorageMaintenanceJob(queued.ID)
		if err != nil {
			return err
		}
		job.Attempts++
		lease := time.Now().Add(5 * time.Minute)
		job.RetryAt = &lease
		if err := queue.SaveStorageMaintenanceJob(job, job.UpdatedAt); err != nil {
			return err
		}
		job, err = queue.GetStorageMaintenanceJob(job.ID)
		if err != nil {
			return err
		}
		claim.Status, claim.RetryAt = "succeeded", nil
		if err := queue.SaveStorageMaintenanceJob(claim, job.UpdatedAt); !errors.Is(err, ErrConflict) {
			t.Fatalf("queue accepted an abandoned attempt's completion: %v", err)
		}
		job.Status, job.RetryAt = "succeeded", nil
		job.Result = map[string]any{"nested": map[string]any{"empty": nil}}
		return queue.SaveStorageMaintenanceJob(job, job.UpdatedAt)
	}); err != nil {
		t.Fatal(err)
	}
	result, err := s.GetStorageMaintenanceJob(queued.ID)
	if err != nil || result.Status != "succeeded" || result.Execute || result.Attempts != 2 {
		t.Fatalf("API did not see preserved intent and replacement evidence: %+v, %v", result, err)
	}
	if nested, ok := result.Result["nested"].(map[string]any); !ok || len(nested) != 1 || nested["empty"] != nil {
		t.Fatalf("completion altered the result payload: %+v", result.Result)
	}
	done := observeMaintenance("worker", "worker", 1)
	if done.Running != 0 || done.Retrying != 0 {
		t.Fatalf("completed claim remained active: %+v", done)
	}
	if done.Handoff != nil || done.RequireHandoffPreview(*done.OwnerAt) == nil {
		t.Fatalf("unrelated completed maintenance job passed as a handoff: %+v", done)
	}
	const marker = "backup-maintenance-handoff/job/v1"
	const probe = "storage_job_123_123456789abc"
	if _, err := s.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value,updated_at) VALUES ($1,$2,$3)`, marker, queued.ID, done.OwnerAt); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.db.Exec(`DELETE FROM fugue_meta WHERE key=$1`, marker); err != nil {
			t.Error(err)
		}
	})
	invalid := observeMaintenance("worker", "worker", 1)
	if invalid.Handoff == nil || invalid.Handoff.Status != "invalid" || invalid.RequireHandoffPreview(*done.OwnerAt) == nil {
		t.Fatalf("accepted a marker pointing to unrelated work: %+v", invalid)
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM fugue_storage_maintenance_jobs WHERE id=$1`, scheduledMaintenance.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `WITH marker AS (UPDATE fugue_meta SET value=$2 WHERE key=$1 RETURNING updated_at)
		INSERT INTO fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
		SELECT $2,'retention','','queued',updated_at,jsonb_build_object('id',$2,'kind','retention','execute',false,
		  'status','queued','attempts',0,'created_at',updated_at,'updated_at',updated_at) FROM marker`, marker, probe); err != nil {
		t.Fatal(err)
	}
	pending := observeMaintenance("worker", "worker", 1)
	if pending.Handoff == nil || pending.Handoff.Status != "queued" || pending.RequireHandoffPreview(*done.OwnerAt) == nil {
		t.Fatalf("uncompleted handoff was not distinguished: %+v", pending)
	}
	if err := replacement.WithBackupMaintenanceQueue(ctx, func(queue backupexecutionpg.BackupMaintenanceQueue) error {
		job, err := queue.GetStorageMaintenanceJob(probe)
		if err != nil {
			return err
		}
		lease := time.Now().Add(5 * time.Minute)
		job.Status, job.Attempts, job.RetryAt = "running", 1, &lease
		if err := queue.SaveStorageMaintenanceJob(job, job.UpdatedAt); err != nil {
			return err
		}
		job, err = queue.GetStorageMaintenanceJob(probe)
		if err != nil {
			return err
		}
		job.Status, job.RetryAt, job.Result = "succeeded", nil, map[string]any{"preview": true, "internal": "fixture"}
		return queue.SaveStorageMaintenanceJob(job, job.UpdatedAt)
	}); err != nil {
		t.Fatal(err)
	}
	verified := observeMaintenance("worker", "worker", 0)
	if err := verified.RequireHandoffPreview(*done.OwnerAt); err != nil {
		t.Fatalf("could not verify the completed preview: %+v (%v)", verified, err)
	}
	if verified.RequireHandoffPreview(done.OwnerAt.Add(-time.Second)) == nil {
		t.Fatal("accepted a preview for a different ownership transfer")
	}
	if verified.RequireRetentionAfter(*done.OwnerAt, verified.ObservedAt) == nil {
		t.Fatal("accepted the handoff preview in place of a fresh executing retention job")
	}
	addRetention := func(id, scope string, created time.Time, preview bool) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, `INSERT INTO fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
			VALUES ($1,'retention',$2,'succeeded',statement_timestamp(),jsonb_build_object('id',$1::text,
				'kind','retention','status','succeeded','execute',true,'attempts',1,'created_at',$3::timestamptz,
				'result',jsonb_build_object('preview',$4::boolean,'private','fixture')))`, id, scope, created, preview); err != nil {
			t.Fatal(err)
		}
	}
	addRetention("private-old-retention", "", verified.ObservedAt, false)
	addRetention("private-retention-preview", "", verified.ObservedAt, true)
	addRetention("private-scoped-retention", "workspace", verified.ObservedAt, false)
	stale := observeMaintenance("worker", "worker", 0)
	if stale.LastRetention == nil || !stale.LastRetention.CreatedAt.Equal(verified.ObservedAt) ||
		stale.RequireRetentionAfter(*done.OwnerAt, verified.ObservedAt) == nil {
		t.Fatalf("older, scoped or preview work did not follow the time floor: %+v", stale)
	}
	addRetention("private-global-retention", "", stale.ObservedAt, false)
	advanced := observeMaintenance("worker", "worker", 0)
	if err := advanced.RequireRetentionAfter(*done.OwnerAt, verified.ObservedAt); err != nil {
		t.Fatalf("fresh completed global retention was rejected: %v", err)
	}
	retentionReport, err := json.Marshal(advanced.LastRetention)
	if err != nil || strings.Contains(string(retentionReport), "private") {
		t.Fatalf("retention evidence exposed a private field: %s (%v)", retentionReport, err)
	}
	err = replacement.WithBackupMaintenanceQueue(ctx, func(queue backupexecutionpg.BackupMaintenanceQueue) error {
		var pid int
		if err := s.db.QueryRowContext(ctx, `SELECT locks.pid FROM pg_locks locks
			CROSS JOIN (SELECT hashtextextended($1,0) AS key) lock_key
			WHERE locks.locktype='advisory' AND locks.database=(SELECT oid FROM pg_database WHERE datname=current_database())
			  AND locks.objsubid=1 AND locks.granted AND locks.mode='ExclusiveLock'
			  AND locks.classid::bigint=((lock_key.key >> 32) & 4294967295)
			  AND locks.objid::bigint=(lock_key.key & 4294967295)`, backupfence.MaintenanceOwnerKey).Scan(&pid); err != nil {
			return err
		}
		var ended bool
		if err := s.db.QueryRowContext(ctx, `SELECT pg_terminate_backend($1,5000)`, pid).Scan(&ended); err != nil {
			return err
		}
		if !ended {
			return errors.New("fixture did not terminate the maintenance lock session")
		}
		if _, err := queue.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "retention", Execute: true}); err == nil {
			t.Fatal("worker scheduled a job after its maintenance lock session died")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func checkBackupMaintenanceRecovery(t *testing.T, queue backupexecutionpg.BackupMaintenanceQueue, run model.BackupRun) error {
	t.Helper()
	wrong := run
	wrong.UpdatedAt = wrong.UpdatedAt.Add(-time.Second)
	if _, err := queue.BackupBackendForLonghornRecovery(wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old run observation obtained a backend credential: %v", err)
	}
	backend, err := queue.BackupBackendForLonghornRecovery(run)
	if err != nil || backend.ID != run.BackendID || backend.Credentials.SecretAccessKey != "fixture-secret" {
		t.Fatalf("eligible run did not receive its bound backend credential: %v", err)
	}
	backupURL := "s3://fixture-backups/backup/snapshot"
	artifact := model.BackupArtifact{
		RunID: run.ID, BackendID: run.BackendID, Target: run.Target,
		Kind: model.BackupArtifactKindLonghornSnapshot, Status: model.BackupArtifactStatusActive, SizeBytes: 12, LogicalBytes: 24,
		Manifest: model.BackupManifest{Metadata: map[string]string{
			"longhorn_backup_url": backupURL, "repository_verification": "referenced_objects_present",
		}},
	}
	if _, err := queue.RecoverCompletedBackupArtifact(artifact, run); !errors.Is(err, ErrConflict) {
		t.Fatalf("recovery ran without the cleanup locks: %v", err)
	}
	ctx := queue.Context()
	locked, err := queue.WithAdvisoryLock(ctx, contract.BackupOrphanManifestGCLock, func() error {
		locked, err := queue.WithAdvisoryLock(ctx, BackupFailedRunObjectGCLock, func() error {
			if _, err := queue.RecoverCompletedBackupArtifact(artifact, wrong); !errors.Is(err, ErrConflict) {
				t.Fatalf("recovery accepted a stale run revision: %v", err)
			}
			if _, err := queue.RecoverCompletedBackupArtifact(artifact, run); err != nil {
				return err
			}
			if _, err := queue.RecoverCompletedBackupArtifact(artifact, run); !errors.Is(err, ErrConflict) {
				t.Fatalf("recovery registered the same run twice: %v", err)
			}
			return nil
		})
		if !locked || err != nil {
			t.Fatalf("recovery could not run under the failed-job cleanup lock: %v", err)
		}
		return nil
	})
	if !locked || err != nil {
		t.Fatalf("recovery could not run under the orphan cleanup lock: %v", err)
	}
	if found, err := queue.BackupArtifactExistsForLonghornURL(backupURL); err != nil || !found {
		t.Fatalf("recovered remote URL was not reserved: %t %v", found, err)
	}
	got, err := queue.GetBackupRun(run.ID, "", true)
	if err != nil || got.Status != "failed" || got.ErrorCode != "fixture-error" || got.ArtifactCount != 1 || got.LogicalBytes != 24 || got.BytesWritten != 12 {
		t.Fatalf("recovery did not preserve the terminal run and update artifact counts: %+v, %v", got, err)
	}
	return nil
}

func checkRestrictedWorkspaceBackup(t *testing.T, s *Store, restricted *backupexecutionpg.BackupExecutionWorker, backendID, tenantID, projectID string) {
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
