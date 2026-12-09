package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestLonghornBackupIsDisabledByDefault(t *testing.T) {
	t.Setenv(longhornBackupEngineEnabledEnv, "")
	testkit.Require(t, !longhornBackupEnabled(), "Longhorn backup must be opt-in")
}

func TestLonghornBackupRequiresExplicitRemoteEngine(t *testing.T) {
	t.Setenv(longhornBackupEngineEnabledEnv, "true")
	testkit.Require(t, longhornBackupEnabled(), "Longhorn backup should be enabled")
	policy := model.NormalizeBackupPolicy(model.BackupPolicy{Target: model.BackupTarget{Type: model.BackupTargetAppDatabase}})
	testkit.Requiref(t, policy.Engine == model.BackupEngineLogicalPGDump, "default engine = %q", policy.Engine)
}

func TestResolveBackupEngineRejectsRemoteRequirementOnLogicalDump(t *testing.T) {
	_, _, err := backupworker.ResolveDatabaseEngine(model.BackupTarget{Type: model.BackupTargetAppDatabase}, model.BackupEngineLogicalPGDump, true)
	testkit.Require(t, err != nil, "expected remote snapshot requirement to reject logical pg_dump")
}

func TestResolveBackupEngineMakesLonghornRemoteExplicit(t *testing.T) {
	target, engine, err := backupworker.ResolveDatabaseEngine(model.BackupTarget{Type: model.BackupTargetAppDatabase}, model.BackupEngineLonghornSnapshot, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(engine != model.BackupEngineLonghornSnapshot || !target.RemoteSnapshotRequired || target.Engine != engine), "expected explicit remote Longhorn target, got engine=%q target=%+v", engine, target)
}

func TestResolveBackupEngineRejectsLonghornForNonDatabaseTarget(t *testing.T) {
	_, _, err := backupworker.ResolveDatabaseEngine(model.BackupTarget{Type: model.BackupTargetPersistentStorage}, model.BackupEngineLonghornSnapshot, false)
	testkit.Require(t, err != nil, "expected Longhorn engine to reject non database target")
}

func TestLonghornObjectNameMalformedResponseDoesNotPanic(t *testing.T) {
	if got := backupworker.LonghornObjectName(map[string]any{"metadata": "malformed"}); got != "" {
		t.Fatalf("expected empty name, got %q", got)
	}
}

func TestLonghornBackupLockConflictIsRetryable(t *testing.T) {
	for _, message := range []string{
		"Longhorn backup failed: failed to acquire lock backupstore/volumes/aa/bb when performing backup create/restore, please try again later",
		"proxy: failed to backup snapshot: failed to create backup: failed to acquire lock backupstore/volumes/aa/bb when performing backup create/restore",
	} {
		testkit.Requiref(t, backupworker.IsLonghornLockConflict(message), "expected Longhorn lock conflict to be retryable: %q", message)
	}
	testkit.Require(t, !(backupworker.IsLonghornLockConflict("Longhorn backup failed: repository is unavailable") || backupworker.IsLonghornLockConflict("failed to acquire lock when listing backups")), "unrelated backup failure must not use lock recovery")
}

func TestLonghornLockRetryPolicyKeepsOtherFailuresBounded(t *testing.T) {
	lockFailure := model.BackupRun{Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase, Engine: model.BackupEngineLonghornSnapshot}, ErrorMessage: "failed to acquire lock when performing backup create/restore"}
	testkit.Require(t, !(backupworker.RetryLimit(lockFailure) != 24 || backupworker.RetryDelay(lockFailure, 4) != time.Hour), "Longhorn create lock conflicts must keep a durable hourly recovery window")
	for _, mutate := range []func(*model.BackupRun){
		func(r *model.BackupRun) { r.Target.Engine = model.BackupEngineLogicalPGDump },
		func(r *model.BackupRun) { r.ErrorMessage = "failed to acquire lock when listing backups" },
	} {
		run := lockFailure
		mutate(&run)
		testkit.Require(t, !(backupworker.RetryLimit(run) != 3 || backupworker.RetryDelay(run, 4) != 30*time.Minute), "unrelated failure received extended retries")
	}
}

func TestLonghornErrorBackupEligibilityIsConservative(t *testing.T) {
	now := time.Now().UTC()
	old := now.Add(-48 * time.Hour).Format(time.RFC3339Nano)
	base := func(status map[string]any) map[string]any {
		return map[string]any{
			"metadata": map[string]any{
				"creationTimestamp": old,
				"labels":            map[string]any{"fugue.pro/backup-run": "run-1"},
			},
			"status": status,
		}
	}
	errorMessage := "failed to acquire lock backupstore/volumes/aa/bb when performing backup create/restore"
	testkit.Require(t, longhornErrorBackupEligible(base(map[string]any{"state": "Error", "error": errorMessage}), now, 24*time.Hour), "old Error CR without remote identity should be eligible")
	for _, status := range []map[string]any{
		{"state": "Completed", "error": errorMessage},
		{"state": "Error", "error": errorMessage, "url": "s3://bucket?backup=b&volume=v"},
		{"state": "Error", "error": errorMessage, "volumeName": "volume"},
		{"state": "Error", "error": errorMessage, "size": "1048576"},
		{"state": "Error", "error": "backup target unavailable"},
	} {
		testkit.Requiref(t, !longhornErrorBackupEligible(base(status), now, 24*time.Hour), "remote/active Longhorn object must not be eligible: %#v", status)
	}
}

func TestDeleteLonghornErrorBackupUsesFreshIdentityAndPreconditions(t *testing.T) {
	now := time.Now().UTC()
	object := map[string]any{
		"metadata": map[string]any{
			"name": "backup-error", "uid": "uid-1", "resourceVersion": "42",
			"finalizers":        []any{"longhorn.io"},
			"creationTimestamp": now.Add(-48 * time.Hour).Format(time.RFC3339Nano),
			"labels":            map[string]any{"fugue.pro/backup-run": "run-1"},
		},
		"spec": map[string]any{"snapshotName": "snapshot-error"},
		"status": map[string]any{
			"state": "Error", "error": "failed to acquire lock backupstore/volumes/aa/bb when performing backup create/restore",
			"url": "", "volumeName": "", "size": "", "progress": 0,
		},
	}
	var deleteOptions map[string]any
	sourcePresent := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/snapshots/") {
			testkit.Require(t, r.Method == http.MethodGet, "failed remote cleanup must preserve its local source")
			if sourcePresent {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": "snapshot-error", "uid": "source-uid", "labels": map[string]any{"fugue.pro/backup-run": "run-1"}},
					"spec":     map[string]any{"volume": "source-volume"},
				})
				return
			}
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodGet:
			_ = json.NewEncoder(w).Encode(object)
		case http.MethodDelete:
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&deleteOptions))
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Fatalf("unexpected method %s", r.Method)
		}
	}))
	defer server.Close()
	client := &kubeLogsClient{baseURL: server.URL, client: server.Client()}
	mustNoErr(t, deleteLonghornErrorBackup(context.Background(), client, "longhorn-system", "backup-error", object, "run-1", now, 24*time.Hour))
	preconditions, _ := deleteOptions["preconditions"].(map[string]any)
	testkit.Requiref(t, !(preconditions["uid"] != "uid-1" || preconditions["resourceVersion"] != "42"), "expected UID/resourceVersion DeleteOptions preconditions, got %#v", deleteOptions)
	sourcePresent = true
	mustNoErr(t, deleteLonghornErrorBackup(context.Background(), client, "longhorn-system", "backup-error", object, "run-1", now, 24*time.Hour))

	object["status"].(map[string]any)["url"] = "s3://bucket?backup=backup-error&volume=volume-1"
	deleteOptions = nil
	if err := deleteLonghornErrorBackup(context.Background(), client, "longhorn-system", "backup-error", object, "run-1", now, 24*time.Hour); err == nil || !strings.Contains(err.Error(), "no longer eligible") {
		t.Fatalf("remote URL must block cleanup, got %v", err)
	}
	testkit.Requiref(t, deleteOptions == nil, "unsafe object unexpectedly reached DELETE: %#v", deleteOptions)
}
