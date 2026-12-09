package store

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/backupfence"
	"fugue/internal/store/internal/backuppg"
	"fugue/internal/testkit"
)

func TestDefaultBackupPolicyIsControlPlaneHourlyRetainThree(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")

	policy := testkit.Must(stateStore.GetBackupPolicy(stateStore.DefaultControlPlaneBackupPolicyID(), "", true))(t)
	testkit.Requiref(t, policy.Target.Type == model.BackupTargetControlPlaneDatabase, "expected control-plane DB target, got %+v", policy.Target)
	testkit.Requiref(t, policy.Scope == model.BackupScopePlatform, "expected platform scope, got %q", policy.Scope)
	testkit.Requiref(t, policy.Schedule == model.BackupDefaultSchedule, "expected default hourly schedule %q, got %q", model.BackupDefaultSchedule, policy.Schedule)
	testkit.Requiref(t, !(policy.RetainCount != model.BackupDefaultRetainCount || policy.Retention.RetainCount != model.BackupDefaultRetainCount), "expected retain count 3, got retain_count=%d retention=%+v", policy.RetainCount, policy.Retention)
	testkit.Require(t, policy.Enabled, "expected default control-plane backup policy to be enabled")
	testkit.Requiref(t, policy.Status == model.BackupPolicyStatusBlockedNoBackend, "expected missing backend to block policy, got %q", policy.Status)
	testkit.Requiref(t, policy.BackendID == "", "expected no backend without R2 env, got %q", policy.BackendID)
}

func TestDefaultBackupPolicyUsesConfiguredPlatformR2Backend(t *testing.T) {
	t.Setenv("FUGUE_DATA_BACKEND_PROVIDER", model.DataBackendProviderCloudflareR2)
	t.Setenv("FUGUE_DATA_R2_ACCOUNT_ID", "acct123")
	t.Setenv("FUGUE_DATA_BACKEND_BUCKET", "fugue-backups")
	t.Setenv("FUGUE_DATA_BACKEND_PREFIX", "prod")
	t.Setenv("FUGUE_DATA_BACKEND_ACCESS_KEY_ID", "access-key")
	t.Setenv("FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY", "secret-key")
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "test-encryption-key")

	stateStore := newStoreTestDatabase(t, "")

	backend := testkit.Must(stateStore.GetBackupBackend(stateStore.DefaultBackupBackendID(), "", true))(t)
	testkit.Requiref(t, backend.Provider == model.DataBackendProviderCloudflareR2, "expected R2 backend, got %+v", backend)
	testkit.Requiref(t, backend.Endpoint == "https://acct123.r2.cloudflarestorage.com", "unexpected R2 endpoint %q", backend.Endpoint)
	testkit.Requiref(t, backend.Prefix == "prod/backups", "expected backup prefix to be nested under data prefix, got %q", backend.Prefix)
	testkit.Requiref(t, !(!backend.FugueManaged || !backend.Billable), "expected default R2 backup backend to be Fugue-managed and billable, got %+v", backend)
	testkit.Requiref(t, !(backend.Credentials.AccessKeyID != "access-key" || backend.Credentials.SecretAccessKey != ""), "expected redacted backend credentials, got %+v", backend.Credentials)

	forUse := testkit.Must(stateStore.GetBackupBackendForUse(stateStore.DefaultBackupBackendID(), "", true))(t)
	testkit.Requiref(t, !(forUse.Credentials.AccessKeyID != "access-key" || forUse.Credentials.SecretAccessKey != "secret-key"), "expected unredacted credentials for backend use, got %+v", forUse.Credentials)

	policy := testkit.Must(stateStore.GetBackupPolicy(stateStore.DefaultControlPlaneBackupPolicyID(), "", true))(t)
	testkit.Requiref(t, policy.BackendID == backend.ID, "expected default policy to use R2 backend %q, got %q", backend.ID, policy.BackendID)
	testkit.Requiref(t, policy.Status == model.BackupPolicyStatusActive, "expected default policy to be active with R2 backend, got %q", policy.Status)
}

func TestDefaultBackupPolicyDisableSurvivesBackendSeedAndRestart(t *testing.T) {
	t.Setenv("FUGUE_DATA_BACKEND_PROVIDER", model.DataBackendProviderCloudflareR2)
	t.Setenv("FUGUE_DATA_R2_ACCOUNT_ID", "acct123")
	t.Setenv("FUGUE_DATA_BACKEND_BUCKET", "fugue-backups")
	t.Setenv("FUGUE_DATA_BACKEND_PREFIX", "prod")
	t.Setenv("FUGUE_DATA_BACKEND_ACCESS_KEY_ID", "access-key")
	t.Setenv("FUGUE_DATA_BACKEND_SECRET_ACCESS_KEY", "secret-key")
	t.Setenv("FUGUE_DATA_CREDENTIAL_ENCRYPTION_KEY", "test-encryption-key")

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)

	const reason = "planned maintenance"
	disabled := testkit.Must(stateStore.SetBackupPolicyEnabled(stateStore.DefaultControlPlaneBackupPolicyID(), "", true, false, reason))(t)
	assertDisabled := func(stage string, policy model.BackupPolicy) {
		t.Helper()
		testkit.Requiref(t, !(policy.Enabled || policy.Status != model.BackupPolicyStatusDisabled || policy.NextRunAt != nil), "expected default policy to remain disabled after %s, got %+v", stage, policy)
		testkit.Requiref(t, policy.DisabledReason == reason, "expected disable reason %q after %s, got %q", reason, stage, policy.DisabledReason)
	}
	assertDisabled("disable", disabled)

	mustNoErr(t, stateStore.SeedDefaultBackupBackendFromEnv())
	afterSeed := testkit.Must(stateStore.GetBackupPolicy(stateStore.DefaultControlPlaneBackupPolicyID(), "", true))(t)
	assertDisabled("backend seed", afterSeed)

	restarted := newStoreTestDatabase(t, storePath)
	afterRestart := testkit.Must(restarted.GetBackupPolicy(restarted.DefaultControlPlaneBackupPolicyID(), "", true))(t)
	assertDisabled("restart", afterRestart)

	due := testkit.Must(restarted.ListDueBackupPolicies(time.Now().UTC().Add(24*time.Hour), 10))(t)
	for _, policy := range due {
		testkit.Requiref(t, policy.ID != restarted.DefaultControlPlaneBackupPolicyID(), "disabled default policy became schedulable after restart: %+v", policy)
	}
}

func TestUserAppBackupPolicyAbsentByDefault(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")

	policies := testkit.Must(stateStore.ListBackupPolicies(BackupPolicyFilter{AppID: "app_test", TargetType: model.BackupTargetAppDatabase, IncludeDisabled: true, PlatformAdmin: true}))(t)
	testkit.Requiref(t, len(policies) == 0, "expected no app database backup policy by default, got %+v", policies)
}

func TestBackupRetentionKeepsLatestSuccessfulArtifacts(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	backend, err := stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "bucket",
		Endpoint: "https://example.r2.cloudflarestorage.com",
	})
	mustNoErr(t, err)
	policy, err := stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name:        "retain-two",
		Target:      model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase},
		BackendID:   backend.ID,
		Enabled:     true,
		Status:      model.BackupPolicyStatusActive,
		Schedule:    model.BackupDefaultSchedule,
		RetainCount: 2,
		Retention:   model.BackupRetentionPolicy{RetainCount: 2, ProtectLatest: 2},
	})
	mustNoErr(t, err)
	base := time.Date(2026, 6, 13, 10, 0, 0, 0, time.UTC)
	var ids []string
	for i := 0; i < 4; i++ {
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
		}))(t)
		claimedAt := time.Now().UTC()
		claimed := testkit.Must(stateStore.ClaimBackupRun(run.ID, "retention-worker", claimedAt, 2*time.Minute))(t)
		artifact := testkit.Must(stateStore.CreateBackupArtifactForRun(model.BackupArtifact{
			RunID:     claimed.ID,
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Kind:      model.BackupArtifactKindControlPlanePGDump,
			ObjectKey: "dump-" + string(rune('a'+i)),
			SizeBytes: int64(100 + i),
			Status:    model.BackupArtifactStatusActive,
			CreatedAt: base.Add(time.Duration(i) * time.Minute),
		}, claimed.LeaseOwner))(t)
		ids = append(ids, artifact.ID)
		if _, err := stateStore.FinishBackupRun(claimed.ID, claimed.LeaseOwner, BackupRunFinish{
			Status:        model.BackupRunStatusSucceeded,
			BytesWritten:  artifact.SizeBytes,
			ArtifactCount: 1,
			FinishedAt:    claimedAt.Add(time.Second),
		}); err != nil {
			t.Fatalf("finish backup run %d: %v", i, err)
		}
	}

	mustNoErr(t, stateStore.ReconcileBackupRetention(policy.ID))
	active := testkit.Must(stateStore.ListBackupArtifacts(BackupArtifactFilter{PolicyID: policy.ID, ActiveOnly: true, PlatformAdmin: true}))(t)
	testkit.Requiref(t, len(active) == 2, "expected 2 active artifacts, got %d: %+v", len(active), active)
	testkit.Requiref(t, !(active[0].ObjectKey != "dump-d" || active[1].ObjectKey != "dump-c"), "expected latest artifacts to remain active, got %+v", active)
	for _, id := range ids[:2] {
		artifact := testkit.Must(stateStore.GetBackupArtifact(id, "", true))(t)
		testkit.Requiref(t, artifact.Status == model.BackupArtifactStatusExpired, "expected artifact %s to expire, got %q", id, artifact.Status)
	}
}

func TestMarkBackupArtifactDeletedEnforcesTenantOwnership(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	createArtifact := func(id, tenantID string) model.BackupArtifact {
		t.Helper()
		artifact := testkit.Must(stateStore.CreateBackupArtifact(model.BackupArtifact{
			ID:        id,
			TenantID:  tenantID,
			Target:    model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenantID},
			Kind:      model.BackupArtifactKindAppPGDump,
			ObjectKey: id + ".dump",
			Status:    model.BackupArtifactStatusActive,
		}))(t)
		return artifact
	}
	attacker := mustCreateTenant(t, stateStore, "backup-attacker")
	victim := mustCreateTenant(t, stateStore, "backup-victim")
	attackerArtifact := createArtifact("artifact_attacker", attacker.ID)
	victimArtifact := createArtifact("artifact_victim", victim.ID)
	platformArtifact := createArtifact("artifact_platform", "")

	for _, artifact := range []model.BackupArtifact{victimArtifact, platformArtifact} {
		if _, err := stateStore.MarkBackupArtifactDeleted(artifact.ID, attacker.ID, false); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected tenant deletion of artifact %q to be hidden, got %v", artifact.ID, err)
		}
		unchanged := testkit.Must(stateStore.GetBackupArtifact(artifact.ID, "", true))(t)
		if unchanged.Status != model.BackupArtifactStatusActive || unchanged.DeletedAt != nil {
			t.Fatalf("artifact %q changed after rejected deletion: %+v", artifact.ID, unchanged)
		}
	}
	deleted := testkit.Must(stateStore.MarkBackupArtifactDeleted(attackerArtifact.ID, attacker.ID, false))(t)
	testkit.Requiref(t, !(deleted.Status != model.BackupArtifactStatusDeleted || deleted.DeletedAt == nil), "expected tenant-owned artifact to be deleted, got %+v", deleted)
	testkit.NoErr(t, testkit.Err(stateStore.MarkBackupArtifactDeleted(victimArtifact.ID, "", true)), "platform admin delete victim artifact")
}

func TestUpsertBackupPolicyValidatesAndRecalculatesSchedule(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	policy := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name:     "six-hour",
		Target:   model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: "app_a"},
		Enabled:  true,
		Status:   model.BackupPolicyStatusActive,
		Schedule: "0 */6 * * *",
	}))(t)
	testkit.Requiref(t, !(policy.NextRunAt == nil || policy.NextRunAt.UTC().Minute() != 0 || policy.NextRunAt.UTC().Hour()%6 != 0), "expected aligned six-hour next run, got %+v", policy)
	originalNext := *policy.NextRunAt
	policy.Schedule = "7 * * * *"
	updated := testkit.Must(stateStore.UpsertBackupPolicy(policy))(t)
	testkit.Requiref(t, !(updated.NextRunAt == nil || updated.NextRunAt.Equal(originalNext) || updated.NextRunAt.Minute() != 7), "expected schedule change to recalculate next run, old=%s updated=%+v", originalNext, updated)

	if _, err := stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name:     "invalid",
		Target:   model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: "app_b"},
		Enabled:  true,
		Status:   model.BackupPolicyStatusActive,
		Schedule: "not cron",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected invalid schedule to return ErrInvalidInput, got %v", err)
	}

	defaulted := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name:    "defaulted",
		Target:  model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: "app_c"},
		Enabled: true,
		Status:  model.BackupPolicyStatusActive,
	}))(t)
	testkit.Requiref(t, !(defaulted.Schedule != model.BackupDefaultSchedule || defaulted.NextRunAt == nil), "expected missing schedule to default safely, got %+v", defaulted)

	invalidDisabled := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name:     "invalid-disabled",
		Target:   model.BackupTarget{Type: model.BackupTargetAppDatabase, AppID: "app_d"},
		Enabled:  false,
		Status:   model.BackupPolicyStatusDisabled,
		Schedule: "not cron",
	}))(t)
	if _, err := stateStore.SetBackupPolicyEnabled(invalidDisabled.ID, "", true, true, ""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected enabling invalid policy to fail validation, got %v", err)
	}
	testkit.NoErr(t, testkit.Err(stateStore.SetBackupPolicyEnabled(invalidDisabled.ID, "", true, false, "disabled by user")), "expected invalid policy kill-switch to remain available")
}

func TestCreateScheduledBackupRunRechecksPolicyDueAndAllowsManualRun(t *testing.T) {
	t.Parallel()

	stateStore, backend, policy := newBackupClaimTestStore(t)
	testkit.Requiref(t, !(policy.NextRunAt == nil || !policy.NextRunAt.After(time.Now().UTC())), "expected newly created policy to be scheduled in the future, got %+v", policy)
	if _, err := stateStore.CreateBackupRun(model.BackupRun{
		PolicyID:  policy.ID,
		Target:    policy.Target,
		BackendID: backend.ID,
		Trigger:   model.BackupRunTriggerScheduled,
		Status:    model.BackupRunStatusPending,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected stale scheduled enqueue to fail when policy is not due, got %v", err)
	}

	manual := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
		PolicyID:  policy.ID,
		Target:    policy.Target,
		BackendID: backend.ID,
		Trigger:   model.BackupRunTriggerManual,
		Status:    model.BackupRunStatusPending,
	}))(t)
	testkit.Requiref(t, !(manual.Trigger != model.BackupRunTriggerManual || manual.Status != model.BackupRunStatusPending), "unexpected manual backup run: %+v", manual)
}

func TestClaimBackupRunIsAtomicAndHonorsRetryDueTime(t *testing.T) {
	t.Parallel()

	t.Run("only one claimant transitions pending to running", func(t *testing.T) {
		stateStore, backend, policy := newBackupClaimTestStore(t)
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
		}))(t)
		now := time.Date(2026, time.July, 12, 12, 30, 0, 0, time.UTC)
		claimed := testkit.Must(stateStore.ClaimBackupRun(run.ID, "worker-a", now, 2*time.Minute))(t)
		wantLockedUntil := now.Add(2 * time.Minute)
		testkit.Requiref(t, !(claimed.Status != model.BackupRunStatusRunning || claimed.LeaseOwner != "worker-a" || claimed.LockedUntil == nil || !claimed.LockedUntil.Equal(wantLockedUntil) || claimed.StartedAt == nil || !claimed.StartedAt.Equal(now)), "unexpected claimed run: %+v", claimed)
		if _, err := stateStore.ClaimBackupRun(run.ID, "worker-b", now, 2*time.Minute); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected second claimant to lose atomically, got %v", err)
		}
	})

	t.Run("future retry cannot be claimed early", func(t *testing.T) {
		stateStore, backend, policy := newBackupClaimTestStore(t)
		now := time.Date(2026, time.July, 12, 12, 30, 0, 0, time.UTC)
		nextRetryAt := now.Add(5 * time.Minute)
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:    policy.ID,
			Target:      policy.Target,
			BackendID:   backend.ID,
			Trigger:     model.BackupRunTriggerRetry,
			Status:      model.BackupRunStatusPending,
			NextRetryAt: &nextRetryAt,
		}))(t)
		if _, err := stateStore.ClaimBackupRun(run.ID, "worker-early", now, 2*time.Minute); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected early retry claim to fail, got %v", err)
		}
		claimed := testkit.Must(stateStore.ClaimBackupRun(run.ID, "worker-due", nextRetryAt, 2*time.Minute))(t)
		testkit.Requiref(t, !(claimed.Status != model.BackupRunStatusRunning || claimed.LeaseOwner != "worker-due"), "unexpected due retry claim: %+v", claimed)
	})

	t.Run("heartbeat and finish are fenced by owner", func(t *testing.T) {
		stateStore, backend, policy := newBackupClaimTestStore(t)
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
		}))(t)
		now := time.Date(2026, time.July, 12, 12, 30, 0, 0, time.UTC)
		testkit.NoErr(t, testkit.Err(stateStore.ClaimBackupRun(run.ID, "worker-owner", now, 2*time.Minute)), "claim backup run")
		if _, err := stateStore.HeartbeatBackupRun(run.ID, "worker-stale", now.Add(time.Minute), 2*time.Minute); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected stale heartbeat to be fenced, got %v", err)
		}
		heartbeatAt := now.Add(time.Minute)
		heartbeat := testkit.Must(stateStore.HeartbeatBackupRun(run.ID, "worker-owner", heartbeatAt, 2*time.Minute))(t)
		testkit.Requiref(t, !(heartbeat.HeartbeatAt == nil || !heartbeat.HeartbeatAt.Equal(heartbeatAt) || heartbeat.LockedUntil == nil || !heartbeat.LockedUntil.Equal(heartbeatAt.Add(2*time.Minute))), "unexpected fenced heartbeat result: %+v", heartbeat)
		finish := BackupRunFinish{Status: model.BackupRunStatusSucceeded, BytesWritten: 42, ArtifactCount: 1, FinishedAt: heartbeatAt.Add(time.Minute)}
		if _, err := stateStore.FinishBackupRun(run.ID, "worker-stale", finish); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected stale finish to be fenced, got %v", err)
		}
		finished := testkit.Must(stateStore.FinishBackupRun(run.ID, "worker-owner", finish))(t)
		testkit.Requiref(t, !(finished.Status != model.BackupRunStatusSucceeded || finished.BytesWritten != 42 || finished.ArtifactCount != 1 || finished.LockedUntil != nil), "unexpected fenced finish result: %+v", finished)
		if _, err := stateStore.FinishBackupRun(run.ID, "worker-owner", finish); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected terminal run to reject repeated finish, got %v", err)
		}
	})

	t.Run("expired owner cannot renew or finish", func(t *testing.T) {
		stateStore, backend, policy := newBackupClaimTestStore(t)
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
		}))(t)
		claimedAt := time.Now().UTC()
		testkit.NoErr(t, testkit.Err(stateStore.ClaimBackupRun(run.ID, "worker-expired", claimedAt, time.Minute)), "claim backup run")
		afterExpiry := claimedAt.Add(time.Minute + time.Second)
		if _, err := stateStore.HeartbeatBackupRun(run.ID, "worker-expired", afterExpiry, time.Minute); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected expired heartbeat to conflict, got %v", err)
		}
		if _, err := stateStore.FinishBackupRun(run.ID, "worker-expired", BackupRunFinish{Status: model.BackupRunStatusSucceeded, FinishedAt: afterExpiry}); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected expired finish to conflict, got %v", err)
		}
	})
}

func TestBackupExecutionOwnerFencesAPIMutationsButAllowsIntent(t *testing.T) {
	state, backend, policy := newBackupClaimTestStore(t)
	ctx := t.Context()
	testkit.NoErr(t, testkit.Err(state.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, backupfence.OwnerKey)))
	if owns, err := state.APIOwnsBackupExecution(ctx); err != nil || owns {
		t.Fatalf("read backup owner: owns=%v err=%v", owns, err)
	}
	requested := model.BackupRun{
		PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Trigger: model.BackupRunTriggerScheduled, Status: model.BackupRunStatusPending,
	}
	if _, err := state.CreateScheduledBackupRun(requested); !errors.Is(err, ErrConflict) {
		t.Fatalf("API scheduler created a run through worker ownership: %v", err)
	}
	due := time.Now().UTC()
	retry := requested
	retry.Trigger, retry.NextRetryAt = model.BackupRunTriggerRetry, &due
	if _, err := state.CreateBackupRetryRun(retry, "unavailable"); !errors.Is(err, ErrConflict) {
		t.Fatalf("API scheduler created a retry through worker ownership: %v", err)
	}
	testkit.NoErr(t, testkit.Err(state.db.ExecContext(ctx, `UPDATE fugue_backup_policies SET next_run_at=$2 WHERE id=$1`, policy.ID, due.Add(-time.Minute))))
	intent, err := state.CreateBackupRun(requested)
	mustNoErr(t, err)
	if _, err = state.ClaimBackupRun(intent.ID, "api-executor", time.Now(), time.Minute); !errors.Is(err, ErrConflict) {
		t.Fatalf("API claimed through worker ownership: %v", err)
	}
	if _, err = state.RecoverStaleBackupRun(intent, due.Add(time.Hour), time.Minute); !errors.Is(err, ErrConflict) {
		t.Fatalf("API recovered a stale run through worker ownership: %v", err)
	}
	testkit.NoErr(t, testkit.Err(state.db.ExecContext(ctx, `UPDATE fugue_backup_policies SET next_run_at = NULL WHERE id=$1`, policy.ID)))
	testkit.NoErr(t, testkit.Err(state.ListDueBackupPolicies(due.Add(time.Hour), 20)))
	if progress, err := state.GetBackupPolicy(policy.ID, "", true); err != nil || progress.NextRunAt != nil {
		t.Fatalf("API repaired the schedule through worker ownership: next=%v err=%v", progress.NextRunAt, err)
	}
	if current, err := state.GetBackupRun(intent.ID, "", true); err != nil || current.Status != model.BackupRunStatusPending || current.LeaseOwner != "" {
		t.Fatalf("intent changed after rejected API claim: status=%v lease=%q err=%v", current.Status, current.LeaseOwner, err)
	}
}

func TestBackupCleanupHoldsLegacyLockAndRejectsOldOwnerAfterTransfer(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	ctx := t.Context()
	for _, lock := range []string{BackupArtifactGCLock, BackupFailedRunObjectGCLock, BackupLonghornErrorGCLock} {
		executed, err := state.WithAPIBackupCleanup(ctx, lock, func() error {
			var canTransfer bool
			check := state.db.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, lock)
			if err := check.Scan(&canTransfer); err != nil {
				return err
			}
			if canTransfer {
				return errors.New("maintenance admitted an ownership transfer during an external operation")
			}
			return nil
		})
		testkit.Requiref(t, !(err != nil || !executed), "legacy cleanup %q did not run under its lock: executed=%v err=%v", lock, executed, err)
	}
	testkit.NoErr(t, testkit.Err(state.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, backupfence.OwnerKey)))
	for _, lock := range []string{BackupArtifactGCLock, BackupFailedRunObjectGCLock, BackupLonghornErrorGCLock} {
		executed, err := state.WithAPIBackupCleanup(ctx, lock, func() error { return errors.New("old writer was called") })
		testkit.Requiref(t, !(err != nil || executed), "retired cleanup %q passed the owner gate: executed=%v err=%v", lock, executed, err)
	}
}

func TestBackupExecutionTransferRejectsWritesFromAnOldClaim(t *testing.T) {
	state, backend, policy := newBackupClaimTestStore(t)
	run := testkit.Must(state.CreateBackupRun(model.BackupRun{
		PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Trigger: model.BackupRunTriggerManual, Status: model.BackupRunStatusPending,
	}))(t)
	now := time.Now().UTC()
	claimed := testkit.Must(state.ClaimBackupRun(run.ID, "old-api", now, 2*time.Minute))(t)
	// Simulate an obsolete process surviving activation with a still-valid
	// per-run token. The role fence is authoritative even in this case.
	testkit.NoErr(t, testkit.Err(state.db.ExecContext(t.Context(), `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, backupfence.OwnerKey)))
	if _, err := state.HeartbeatBackupRun(run.ID, claimed.LeaseOwner, now.Add(time.Second), 2*time.Minute); !errors.Is(err, ErrConflict) {
		t.Fatalf("old API renewed its claim: %v", err)
	}
	if _, err := state.CreateBackupArtifactForRun(model.BackupArtifact{
		RunID: run.ID, PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Kind: model.BackupArtifactKindControlPlanePGDump, ObjectKey: "old.dump", Status: model.BackupArtifactStatusActive,
	}, claimed.LeaseOwner); !errors.Is(err, ErrConflict) {
		t.Fatalf("old API persisted an artifact: %v", err)
	}
	if _, err := state.FinishBackupRun(run.ID, claimed.LeaseOwner, BackupRunFinish{Status: model.BackupRunStatusSucceeded, FinishedAt: now.Add(time.Second)}); !errors.Is(err, ErrConflict) {
		t.Fatalf("old API finished its claim: %v", err)
	}
	if observed, err := state.GetBackupRun(run.ID, "", true); err != nil || observed.Status != model.BackupRunStatusRunning || !observed.UpdatedAt.Equal(claimed.UpdatedAt) {
		t.Fatalf("a rejected write changed the run: status=%s updated_at=%v err=%v", observed.Status, observed.UpdatedAt, err)
	}
	if exists, err := state.BackupArtifactExistsForRun(run.ID); err != nil || exists {
		t.Fatalf("a rejected write changed the artifacts: exists=%v err=%v", exists, err)
	}
}

func TestBackupExecutionAttemptExcludesHandoffAndRecoveryThroughSideEffects(t *testing.T) {
	state, backend, policy := newBackupClaimTestStore(t)
	ctx := t.Context()
	started := time.Now().UTC().Add(-5 * time.Minute)
	run, err := state.CreateBackupRun(model.BackupRun{
		PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Trigger: model.BackupRunTriggerManual, Status: model.BackupRunStatusPending,
	})
	mustNoErr(t, err)
	var claim model.BackupRun
	executed, err := state.WithBackupExecutionAttempt(ctx, run.ID, func() {
		var handoffAdmitted bool
		if err := state.db.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, backupfence.OwnerKey).Scan(&handoffAdmitted); err != nil || handoffAdmitted {
			t.Fatalf("handoff during pre-claim coordination: admitted=%v err=%v", handoffAdmitted, err)
		}
		claimed := testkit.Must(state.ClaimBackupRun(run.ID, "attempt-one", started, time.Minute))(t)
		claim = claimed
		if sameRun, err := state.WithBackupExecutionAttempt(ctx, run.ID, func() { t.Fatal("second attempt ran concurrently") }); err != nil || sameRun {
			t.Fatalf("second attempt was admitted: %v %v", sameRun, err)
		}
		if _, err := state.RecoverStaleBackupRun(claim, time.Now(), time.Minute); !errors.Is(err, ErrConflict) {
			t.Fatalf("expired claim was recovered while the engine can still write: %v", err)
		}
	})
	testkit.Requiref(t, !(err != nil || !executed), "expected admitted attempt: %v %v", executed, err)
	if recovered, err := state.RecoverStaleBackupRun(claim, time.Now(), time.Minute); err != nil || recovered.Status != model.BackupRunStatusFailed {
		t.Fatalf("expired claim must be recoverable after exit: %s %v", recovered.Status, err)
	}
	testkit.NoErr(t, testkit.Err(state.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, backupfence.OwnerKey)))
	if stopped, err := state.WithBackupExecutionAttempt(ctx, run.ID, func() { t.Fatal("retired API reached coordination") }); err != nil || stopped {
		t.Fatalf("retired API passed attempt admission: %v %v", stopped, err)
	}
}

func TestBackupExecutionHandoffDrainsClaimsAndCleanupAndPreservesPending(t *testing.T) {
	state, backend, policy := newBackupClaimTestStore(t)
	ctx := t.Context()
	pending, err := state.CreateBackupRun(model.BackupRun{
		PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Trigger: model.BackupRunTriggerManual, Status: model.BackupRunStatusPending,
	})
	mustNoErr(t, err)
	readLease := func(context.Context) (bool, error) { return true, nil }
	mustNotReadLease := func(context.Context) (bool, error) {
		return false, errors.New("coordination check ran before the database was drained")
	}
	assertNotTransferred := func(verify func(context.Context) (bool, error)) {
		t.Helper()
		if applied, err := state.TransferBackupExecutionToWorker(ctx, verify); applied || err != nil {
			t.Fatalf("premature handoff applied=%v err=%v", applied, err)
		}
	}
	for _, lock := range []string{BackupArtifactGCLock, BackupFailedRunObjectGCLock, BackupLonghornErrorGCLock} {
		acquired, err := state.WithAPIBackupCleanup(ctx, lock, func() error {
			assertNotTransferred(mustNotReadLease)
			return nil
		})
		testkit.Requiref(t, !(!acquired || err != nil), "acquire cleanup lock %q: %v %v", lock, acquired, err)
	}
	acquired, err := state.WithBackupExecutionAttempt(ctx, pending.ID, func() { assertNotTransferred(mustNotReadLease) })
	testkit.Requiref(t, !(!acquired || err != nil), "acquire attempt lock: %v %v", acquired, err)
	claim, err := state.ClaimBackupRun(pending.ID, "crashed-api", time.Now().Add(-time.Hour), time.Minute)
	mustNoErr(t, err)
	assertNotTransferred(mustNotReadLease)
	testkit.NoErr(t, testkit.Err(state.RecoverStaleBackupRun(claim, time.Now(), time.Minute)))
	assertNotTransferred(func(context.Context) (bool, error) { return false, nil })
	pending, err = state.CreateBackupRun(model.BackupRun{
		PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Trigger: model.BackupRunTriggerManual, Status: model.BackupRunStatusPending,
	})
	mustNoErr(t, err)
	if applied, err := state.TransferBackupExecutionToWorker(ctx, readLease); !applied || err != nil {
		t.Fatalf("drained handoff applied=%v err=%v", applied, err)
	}
	if applied, err := state.TransferBackupExecutionToWorker(ctx, mustNotReadLease); !applied || err != nil {
		t.Fatalf("repeated handoff applied=%v err=%v", applied, err)
	}
	if _, err := state.ClaimBackupRun(pending.ID, "old-api", time.Now(), time.Minute); !errors.Is(err, ErrConflict) {
		t.Fatalf("old API claimed pending intent after handoff: %v", err)
	}
	got, err := state.GetBackupRun(pending.ID, "", true)
	testkit.Requiref(t, !(err != nil || got.Status != model.BackupRunStatusPending || got.LeaseOwner != "" || !got.UpdatedAt.Equal(pending.UpdatedAt)), "handoff changed accepted intent: status=%v owner=%q err=%v", got.Status, got.LeaseOwner, err)
}

func TestRecoverStaleLonghornBackupRunRequeuesWithoutFinishing(t *testing.T) {
	stateStore, backend, policy := newBackupClaimTestStore(t)
	policy.Engine = model.BackupEngineLonghornSnapshot
	policy.Target.Engine = model.BackupEngineLonghornSnapshot
	policy.Target.RemoteSnapshotRequired = true
	policy = testkit.Must(stateStore.UpsertBackupPolicy(policy))(t)
	staleHeartbeat := time.Now().UTC().Add(-10 * time.Minute)
	staleLock := staleHeartbeat.Add(time.Minute)
	run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
		PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID,
		Trigger: model.BackupRunTriggerManual, Status: model.BackupRunStatusRunning,
		LeaseOwner: "worker-owner", LockedUntil: &staleLock, HeartbeatAt: &staleHeartbeat,
	}))(t)
	recovered := testkit.Must(stateStore.RecoverStaleBackupRun(run, time.Now().UTC(), 2*time.Minute))(t)
	testkit.Requiref(t, !(recovered.Status != model.BackupRunStatusPending || recovered.LeaseOwner != "" || recovered.FinishedAt != nil || recovered.ErrorCode != "" || recovered.NextRetryAt == nil), "Longhorn run was not safely requeued: %+v", recovered)
}

func TestCreateBackupArtifactForRunFencesLeaseAndDefersPolicySuccess(t *testing.T) {
	t.Parallel()

	t.Run("owned artifact is persisted but policy advances only after finish", func(t *testing.T) {
		stateStore, backend, policy := newBackupClaimTestStore(t)
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
		}))(t)
		claimedAt := time.Now().UTC().Truncate(time.Microsecond)
		claimed := testkit.Must(stateStore.ClaimBackupRun(run.ID, "artifact-worker", claimedAt, 2*time.Minute))(t)
		artifactInput := model.BackupArtifact{
			RunID:        claimed.ID,
			PolicyID:     policy.ID,
			Target:       policy.Target,
			BackendID:    backend.ID,
			Kind:         model.BackupArtifactKindControlPlanePGDump,
			ObjectKey:    "fenced.dump",
			SizeBytes:    42,
			LogicalBytes: 84,
			Status:       model.BackupArtifactStatusActive,
		}
		if _, err := stateStore.CreateBackupArtifactForRun(artifactInput, "wrong-worker"); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected wrong artifact owner to conflict, got %v", err)
		}
		artifact := testkit.Must(stateStore.CreateBackupArtifactForRun(artifactInput, claimed.LeaseOwner))(t)
		beforeFinish := testkit.Must(stateStore.GetBackupPolicy(policy.ID, "", true))(t)
		testkit.Requiref(t, !(beforeFinish.LastSuccessfulRunID != "" || beforeFinish.LastSuccessfulAt != nil), "artifact insertion advanced policy success before finish: %+v", beforeFinish)
		finishedAt := claimedAt.Add(time.Minute)
		testkit.NoErr(t, testkit.Err(stateStore.FinishBackupRun(claimed.ID, claimed.LeaseOwner, BackupRunFinish{Status: model.BackupRunStatusSucceeded, BytesWritten: artifact.SizeBytes, ArtifactCount: 1, FinishedAt: finishedAt})), "finish backup run")
		afterFinish := testkit.Must(stateStore.GetBackupPolicy(policy.ID, "", true))(t)
		testkit.Requiref(t, !(afterFinish.LastSuccessfulRunID != claimed.ID || afterFinish.LastSuccessfulAt == nil || !afterFinish.LastSuccessfulAt.Equal(finishedAt)), "successful fenced finish did not advance policy: %+v", afterFinish)
	})

	t.Run("expired owner cannot persist active artifact", func(t *testing.T) {
		stateStore, backend, policy := newBackupClaimTestStore(t)
		run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Trigger:   model.BackupRunTriggerManual,
			Status:    model.BackupRunStatusPending,
		}))(t)
		claimedAt := time.Now().UTC().Add(-2 * time.Minute)
		claimed := testkit.Must(stateStore.ClaimBackupRun(run.ID, "expired-artifact-worker", claimedAt, time.Minute))(t)
		if _, err := stateStore.CreateBackupArtifactForRun(model.BackupArtifact{
			RunID:     claimed.ID,
			PolicyID:  policy.ID,
			Target:    policy.Target,
			BackendID: backend.ID,
			Kind:      model.BackupArtifactKindControlPlanePGDump,
			ObjectKey: "must-not-persist.dump",
			Status:    model.BackupArtifactStatusActive,
		}, claimed.LeaseOwner); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected expired artifact writer to conflict, got %v", err)
		}
		artifacts := testkit.Must(stateStore.ListBackupArtifacts(BackupArtifactFilter{RunID: claimed.ID, PlatformAdmin: true}))(t)
		testkit.Requiref(t, len(artifacts) == 0, "expired worker persisted active artifact: %+v", artifacts)
	})
}

func newBackupClaimTestStore(t *testing.T) (*Store, model.BackupBackend, model.BackupPolicy) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	backend := testkit.Must(stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "claim-r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "claim-bucket",
		Endpoint: "https://example.r2.cloudflarestorage.com",
	}))(t)
	policy := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name:      "claim-policy",
		Target:    model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase},
		BackendID: backend.ID,
		Enabled:   true,
		Status:    model.BackupPolicyStatusActive,
		Schedule:  model.BackupDefaultSchedule,
	}))(t)
	return stateStore, backend, policy
}

func newManagedPostgresBackupInterlockTestStore(t *testing.T) (*Store, model.App, model.BackingService, model.BackupBackend) {
	t.Helper()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Backup Suspend Interlock")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	testkit.NoErr(t, testkit.Err(stateStore.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 4000, MemoryMebibytes: 8192, StorageGibibytes: 20})), "raise tenant capacity")
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "postgres-app", "", model.AppSpec{
		Image:     "ghcr.io/example/app:latest",
		RuntimeID: model.DefaultManagedRuntimeID,
		Replicas:  1,
		Postgres:  &model.AppPostgresSpec{Database: "appdb", User: "appuser", Password: "secret", StorageSize: "1Gi"},
	}))(t)
	zero := 0
	scale := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeScale, AppID: app.ID, DesiredReplicas: &zero}))(t)
	testkit.NoErr(t, testkit.Err(stateStore.CompleteManagedOperation(scale.ID, "", "app disabled")), "complete scale-to-zero operation")
	app = testkit.Must(stateStore.GetApp(app.ID))(t)
	var service model.BackingService
	for idx := range app.BackingServices {
		candidate := app.BackingServices[idx]
		if candidate.Type == model.BackingServiceTypePostgres && candidate.Spec.Postgres != nil {
			service = candidate
			break
		}
	}
	testkit.Require(t, service.ID != "", "managed postgres backing service not found")
	backend := testkit.Must(stateStore.CreateBackupBackend(model.BackupBackend{
		TenantID: tenant.ID,
		Name:     "tenant-r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "tenant-bucket",
		Endpoint: "https://tenant.example.r2.cloudflarestorage.com",
	}))(t)
	return stateStore, app, service, backend
}

func managedPostgresInterlockBackupRun(app model.App, service model.BackingService, backend model.BackupBackend, trigger string) model.BackupRun {
	return model.BackupRun{
		TenantID:  app.TenantID,
		ProjectID: app.ProjectID,
		AppID:     app.ID,
		Target: model.BackupTarget{
			Type:        model.BackupTargetAppDatabase,
			TenantID:    app.TenantID,
			ProjectID:   app.ProjectID,
			AppID:       app.ID,
			ServiceName: service.Spec.Postgres.ServiceName,
			Database:    service.Spec.Postgres.Database,
		},
		BackendID: backend.ID,
		Trigger:   trigger,
		Status:    model.BackupRunStatusPending,
	}
}

func TestBackupUsageCountsBillableR2BytesWithMarkup(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	for _, artifact := range []model.BackupArtifact{
		{
			TenantID:     "tenant_a",
			Target:       model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: "tenant_a", AppID: "app_a"},
			Kind:         model.BackupArtifactKindAppPGDump,
			SizeBytes:    100,
			Status:       model.BackupArtifactStatusActive,
			Billable:     true,
			BillingClass: "r2-standard",
		},
		{
			TenantID:     "tenant_a",
			Target:       model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: "tenant_a", AppID: "app_a"},
			Kind:         model.BackupArtifactKindAppPGDump,
			SizeBytes:    50,
			Status:       model.BackupArtifactStatusDeleted,
			Billable:     true,
			BillingClass: "r2-standard",
		},
		{
			TenantID:  "tenant_b",
			Target:    model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: "tenant_b", AppID: "app_b"},
			Kind:      model.BackupArtifactKindAppPGDump,
			SizeBytes: 75,
			Status:    model.BackupArtifactStatusActive,
			Billable:  true,
		},
		{
			TenantID:  "tenant_a",
			Target:    model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: "tenant_a", AppID: "app_a"},
			Kind:      model.BackupArtifactKindAppPGDump,
			SizeBytes: 25,
			Status:    model.BackupArtifactStatusActive,
			Billable:  false,
		},
	} {
		seedStoreTestIdentity(t, stateStore, artifact.TenantID, "", "")
		testkit.NoErr(t, testkit.Err(stateStore.CreateBackupArtifact(artifact)), "create usage artifact")
	}

	tenantUsage := testkit.Must(stateStore.BackupUsage("tenant_a", false))(t)
	testkit.Requiref(t, tenantUsage.BillableBytes == 100, "expected tenant billable bytes 100, got %d", tenantUsage.BillableBytes)
	testkit.Requiref(t, !(tenantUsage.MarkupPercent != model.BackupR2MarkupPercent || tenantUsage.EffectiveMultiplier != 1.05), "expected 5%% markup and 1.05 multiplier, got %+v", tenantUsage)

	platformUsage := testkit.Must(stateStore.BackupUsage("", true))(t)
	testkit.Requiref(t, platformUsage.BillableBytes == 175, "expected platform billable bytes 175, got %d", platformUsage.BillableBytes)
}

func TestListBackupUsageArtifactsIsUnpaginatedTenantScopedAndIncludesCleanupMarkers(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	deletedAt := time.Now().UTC().Add(-2 * time.Hour)
	seedStoreTestIdentity(t, stateStore, "tenant_a", "", "")
	seedStoreTestIdentity(t, stateStore, "tenant_b", "", "")
	backend := testkit.Must(stateStore.CreateBackupBackend(model.BackupBackend{ID: "backup_backend_usage", Name: "usage", Provider: model.DataBackendProviderCloudflareR2, Bucket: "bucket", Endpoint: "https://example.r2.cloudflarestorage.com"}))(t)
	run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase}, BackendID: backend.ID}))(t)
	for index := 0; index < 525; index++ {
		tenantID := "tenant_a"
		if index >= 500 {
			tenantID = "tenant_b"
		}
		status := model.BackupArtifactStatusActive
		var artifactDeletedAt *time.Time
		if index == 0 {
			status = model.BackupArtifactStatusDeleted
			artifactDeletedAt = &deletedAt
		}
		testkit.NoErr(t, testkit.Err(stateStore.CreateBackupArtifact(model.BackupArtifact{
			ID:                fmt.Sprintf("usage-artifact-%03d", index),
			RunID:             run.ID,
			TenantID:          tenantID,
			Target:            model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenantID, AppID: "app_usage"},
			BackendID:         "backup_backend_usage",
			Kind:              model.BackupArtifactKindAppPGDump,
			ObjectKey:         fmt.Sprintf("apps/%s/project/app/backup_run_usage_%03d/database.dump", tenantID, index),
			ManifestObjectKey: fmt.Sprintf("apps/%s/project/app/backup_run_usage_%03d/manifest.json", tenantID, index),
			Status:            status,
			DeletedAt:         artifactDeletedAt,
		})))
	}
	physicalDeletedAt := time.Now().UTC().Truncate(time.Microsecond)
	mustNoErr(t, stateStore.MarkBackupArtifactPhysicalDeleted("usage-artifact-000", physicalDeletedAt))

	tenantArtifacts := testkit.Must(stateStore.ListBackupUsageArtifacts("tenant_a", false))(t)
	testkit.Requiref(t, len(tenantArtifacts) == 500, "tenant usage artifact count = %d, want 500 without history truncation", len(tenantArtifacts))
	var markerFound bool
	for _, artifact := range tenantArtifacts {
		if artifact.Artifact.ID == "usage-artifact-000" {
			markerFound = artifact.PhysicalDeletedAt != nil && artifact.PhysicalDeletedAt.Equal(physicalDeletedAt)
		}
	}
	testkit.Require(t, markerFound, "physical cleanup marker missing")

	platformArtifacts := testkit.Must(stateStore.ListBackupUsageArtifacts("", true))(t)
	testkit.Requiref(t, len(platformArtifacts) == 525, "platform usage artifact count = %d, want 525", len(platformArtifacts))
}

func TestBackupArtifactManifestIsSelfDescribing(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	target := model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase, Component: "control-plane-postgres"}
	testkit.NoErr(t, testkit.Err(stateStore.CreateBackupRun(model.BackupRun{ID: "backup_run_123", Target: target})))
	artifact := testkit.Must(stateStore.CreateBackupArtifact(model.BackupArtifact{
		RunID:             "backup_run_123",
		PolicyID:          stateStore.DefaultControlPlaneBackupPolicyID(),
		Target:            target,
		Kind:              model.BackupArtifactKindControlPlanePGDump,
		Version:           "before-upgrade",
		ObjectKey:         "backups/control-plane/run/control-plane.dump",
		ManifestObjectKey: "backups/control-plane/run/manifest.json",
		SHA256:            "0123456789abcdef",
		SizeBytes:         1024,
		LogicalBytes:      2048,
		Status:            model.BackupArtifactStatusActive,
	}))(t)
	testkit.Requiref(t, artifact.ManifestDigest != "", "expected manifest digest, got %+v", artifact)
	testkit.Requiref(t, artifact.Manifest.SchemaVersion == "fugue.backup/v1", "expected manifest schema version, got %+v", artifact.Manifest)
	testkit.Requiref(t, !(artifact.Manifest.RunID != artifact.RunID || artifact.Manifest.PolicyID != artifact.PolicyID), "expected manifest to reference run and policy, got %+v", artifact.Manifest)
	testkit.Requiref(t, !(artifact.Manifest.Target.Type != target.Type || artifact.Manifest.ObjectKey != artifact.ObjectKey || artifact.Manifest.SHA256 != artifact.SHA256), "expected self-describing manifest, got %+v", artifact.Manifest)
}

func TestBackupBackendValidationRejectsInvalidProvider(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	if _, err := stateStore.CreateBackupBackend(model.BackupBackend{Name: "bad", Provider: "nfs"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected invalid provider error, got %v", err)
	}
	if _, err := stateStore.CreateBackupBackend(model.BackupBackend{Name: "missing-bucket", Provider: model.DataBackendProviderCloudflareR2}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected missing bucket error, got %v", err)
	}
}

func TestBackupListWithoutTargetTypeIncludesAppScopedItems(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	backend := testkit.Must(stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "bucket",
		Endpoint: "https://example.r2.cloudflarestorage.com",
	}))(t)
	target := model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: "tenant_a", ProjectID: "project_a", AppID: "app_a", Database: "appdb"}
	seedStoreTestIdentity(t, stateStore, target.TenantID, target.ProjectID, target.AppID)
	policy := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{
		TenantID:  "tenant_a",
		ProjectID: "project_a",
		AppID:     "app_a",
		Name:      "app-db",
		Target:    target,
		BackendID: backend.ID,
		Enabled:   true,
		Status:    model.BackupPolicyStatusActive,
		Schedule:  model.BackupDefaultSchedule,
	}))(t)
	run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
		PolicyID:  policy.ID,
		TenantID:  "tenant_a",
		ProjectID: "project_a",
		AppID:     "app_a",
		Target:    target,
		BackendID: backend.ID,
		Trigger:   model.BackupRunTriggerManual,
		Status:    model.BackupRunStatusFailed,
	}))(t)
	artifact := testkit.Must(stateStore.CreateBackupArtifact(model.BackupArtifact{
		RunID:     run.ID,
		PolicyID:  policy.ID,
		TenantID:  "tenant_a",
		ProjectID: "project_a",
		AppID:     "app_a",
		Target:    target,
		BackendID: backend.ID,
		Kind:      model.BackupArtifactKindAppPGDump,
		ObjectKey: "app.dump",
		Status:    model.BackupArtifactStatusActive,
	}))(t)

	policies := testkit.Must(stateStore.ListBackupPolicies(BackupPolicyFilter{AppID: "app_a", PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(policies) != 1 || policies[0].ID != policy.ID), "expected app policy without target type filter, got %+v", policies)
	runs := testkit.Must(stateStore.ListBackupRuns(BackupRunFilter{AppID: "app_a", PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(runs) != 1 || runs[0].ID != run.ID), "expected app run without target type filter, got %+v", runs)
	artifacts := testkit.Must(stateStore.ListBackupArtifacts(BackupArtifactFilter{AppID: "app_a", PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(artifacts) != 1 || artifacts[0].ID != artifact.ID), "expected app artifact without target type filter, got %+v", artifacts)
}

func TestPolicyBackedAppDatabaseRunPersistsCurrentPlacementWithoutChangingIdentity(t *testing.T) {
	clearDefaultDataBackendEnv(t)

	stateStore := newStoreTestDatabase(t, "")
	backend := testkit.Must(stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "r2",
		Provider: model.DataBackendProviderCloudflareR2,
		Bucket:   "bucket",
		Endpoint: "https://example.r2.cloudflarestorage.com",
	}))(t)
	oldTarget := model.BackupTarget{
		Type:        model.BackupTargetAppDatabase,
		TenantID:    "tenant_a",
		ProjectID:   "project_a",
		AppID:       "app_a",
		RuntimeID:   "runtime_old",
		ServiceName: "postgres-old",
		Database:    "app_old",
	}
	seedStoreTestIdentity(t, stateStore, oldTarget.TenantID, oldTarget.ProjectID, oldTarget.AppID)
	policy := testkit.Must(stateStore.UpsertBackupPolicy(model.BackupPolicy{
		TenantID:  oldTarget.TenantID,
		ProjectID: oldTarget.ProjectID,
		AppID:     oldTarget.AppID,
		Name:      "app-db",
		Target:    oldTarget,
		BackendID: backend.ID,
		Enabled:   true,
		Status:    model.BackupPolicyStatusActive,
		Schedule:  model.BackupDefaultSchedule,
	}))(t)
	currentTarget := oldTarget
	currentTarget.RuntimeID = "runtime_current"
	currentTarget.ServiceName = "postgres-current"
	currentTarget.Database = "app_current"
	run := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
		PolicyID:  policy.ID,
		TenantID:  policy.TenantID,
		ProjectID: policy.ProjectID,
		AppID:     policy.AppID,
		Target:    currentTarget,
		BackendID: backend.ID,
		Trigger:   model.BackupRunTriggerManual,
		Status:    model.BackupRunStatusFailed,
	}))(t)
	testkit.Requiref(t, backuppg.TargetsEqual(run.Target, currentTarget), "expected run to persist current placement, got %+v", run.Target)
	saved := testkit.Must(stateStore.GetBackupPolicy(policy.ID, "", true))(t)
	testkit.Requiref(t, backuppg.TargetsEqual(saved.Target, currentTarget), "expected policy placement to be rebound atomically with run creation, got %+v", saved.Target)

	spoofed := currentTarget
	spoofed.AppID = "app_other"
	spoofed.RuntimeID = "runtime_other"
	second := testkit.Must(stateStore.CreateBackupRun(model.BackupRun{
		PolicyID:  policy.ID,
		TenantID:  policy.TenantID,
		ProjectID: policy.ProjectID,
		AppID:     policy.AppID,
		Target:    spoofed,
		BackendID: backend.ID,
		Trigger:   model.BackupRunTriggerManual,
		Status:    model.BackupRunStatusFailed,
	}))(t)
	testkit.Requiref(t, backuppg.TargetsEqual(second.Target, currentTarget), "expected stable policy identity to reject proposed target replacement, got %+v", second.Target)
}
