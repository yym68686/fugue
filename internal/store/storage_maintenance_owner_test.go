package store

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
)

const testBackupMaintenanceOwnerKey = "backup-maintenance-writer/v1"

func TestPostgresStorageMaintenanceOwnerPreservesIntents(t *testing.T) {
	const fixture = "storage-maintenance-owner"
	api := newStoreTestDatabase(t, fixture)
	peer := newStoreTestDatabase(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Assert the literal legacy lock, independent of the new implementation.
	const legacyLock = "fugue-storage-maintenance-v1"
	runs := 0
	backupRuns := 0
	run := func(_ APIStorageMaintenanceQueue, includeBackup bool) error {
		runs++
		if includeBackup {
			backupRuns++
		}
		return nil
	}
	if held, err := peer.WithAdvisoryLock(ctx, legacyLock, func() error {
		return api.WithAPIStorageMaintenance(ctx, run)
	}); err != nil || !held || runs != 0 {
		t.Fatalf("legacy executor was not exclusive: held=%v runs=%d err=%v", held, runs, err)
	}
	if err := api.WithAPIStorageMaintenance(ctx, func(queue APIStorageMaintenanceQueue, includeBackup bool) error {
		held, err := peer.WithAdvisoryLock(ctx, legacyLock, nil)
		if held || err != nil {
			t.Errorf("another executor or transfer entered the active pass: held=%v err=%v", held, err)
		}
		return run(queue, includeBackup)
	}); err != nil || runs != 1 || backupRuns != 1 {
		t.Fatalf("missing owners did not preserve the API executor: runs=%d backup=%d err=%v", runs, backupRuns, err)
	}
	setOwner := func(key, owner string) {
		t.Helper()
		held, err := peer.WithAdvisoryLock(ctx, legacyLock, func() error {
			_, err := peer.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, key, owner)
			return err
		})
		if !held || err != nil {
			t.Fatalf("could not update fixture owner: held=%v err=%v", held, err)
		}
	}
	setOwner(testBackupMaintenanceOwnerKey, "worker")
	if err := api.WithAPIStorageMaintenance(ctx, run); err != nil || runs != 2 || backupRuns != 1 {
		t.Fatalf("backup transfer affected workspace ownership or allowed API backup work: runs=%d backup=%d err=%v", runs, backupRuns, err)
	}
	setOwner(testBackupMaintenanceOwnerKey, "unknown")
	if err := api.WithAPIStorageMaintenance(ctx, run); err == nil || runs != 3 || backupRuns != 1 {
		t.Fatalf("unknown backup owner did not fence only the backup lane: runs=%d backup=%d err=%v", runs, backupRuns, err)
	}
	setOwner(storageMaintenanceOwnerKey, "worker")
	if err := api.WithAPIStorageMaintenance(ctx, run); err != nil || runs != 3 {
		t.Fatalf("API ran after simulated transfer: runs=%d err=%v", runs, err)
	}
	created, err := api.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "backup-cleanup", Execute: true})
	if err != nil {
		t.Fatal(err)
	}
	if observed, err := peer.GetStorageMaintenanceJob(created.ID); err != nil || observed.Status != "queued" || observed.Attempts != 0 {
		t.Fatalf("foreground intent was not persisted intact: job=%+v err=%v", observed, err)
	}
	setOwner(storageMaintenanceOwnerKey, "unknown")
	if err := api.WithAPIStorageMaintenance(ctx, run); err == nil || runs != 3 {
		t.Fatalf("unknown owner did not fail closed: runs=%d err=%v", runs, err)
	}
}

func TestPostgresAPIStorageMaintenanceCannotWriteAfterLockSessionDies(t *testing.T) {
	const fixture = "storage-maintenance-session-loss"
	api := newStoreTestDatabase(t, fixture)
	peer := newStoreTestDatabase(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	job, err := api.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "backup-cleanup", Execute: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := api.WithAPIStorageMaintenance(ctx, func(queue APIStorageMaintenanceQueue, includeBackup bool) error {
		if !includeBackup {
			t.Fatal("API should initially own backup maintenance")
		}
		var pid int
		if err := queue.conn.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			return err
		}
		var ended bool
		if err := peer.db.QueryRowContext(ctx, `SELECT pg_terminate_backend($1,5000)`, pid).Scan(&ended); err != nil {
			return err
		}
		if !ended {
			t.Fatal("the fixture did not terminate the API lock session")
		}
		if held, err := peer.WithAdvisoryLock(ctx, storageMaintenanceLock, func() error {
			_, err := peer.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, testBackupMaintenanceOwnerKey)
			return err
		}); err != nil || !held {
			t.Fatalf("transfer required the old API lock: held=%v err=%v", held, err)
		}
		job.Status, job.Attempts = "running", 1
		if err := queue.SaveStorageMaintenanceJob(job, job.UpdatedAt); err == nil {
			t.Fatal("old API claim succeeded after the lock session died")
		}
		if _, err := queue.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "retention", Execute: true}); err == nil {
			t.Fatal("old API scheduled another job after the lock session died")
		}
		if err := reconcileRetentionCandidates(ctx, queue.conn, model.BackupPolicy{ID: "unused"}, false); !errors.Is(err, sql.ErrConnDone) {
			t.Fatalf("old API attempted a retention transaction without its lock session: %v", err)
		}
		if _, err := createBackupArtifactTransaction(ctx, queue.conn, model.BackupArtifact{}, "", nil); !errors.Is(err, sql.ErrConnDone) {
			t.Fatalf("old API attempted a recovery transaction without its lock session: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := api.WithAPIStorageMaintenance(ctx, func(queue APIStorageMaintenanceQueue, includeBackup bool) error {
		if includeBackup || !errors.Is(queue.ReconcileBackupRetention("unused"), ErrConflict) {
			t.Fatal("replacement API acquired the worker-owned lane")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if observed, err := peer.GetStorageMaintenanceJob(job.ID); err != nil || observed.Status != "queued" || observed.Attempts != 0 {
		t.Fatalf("old API changed the queued intent: %+v, err=%v", observed, err)
	}
}

func TestPostgresAPIWorkspaceQueueCannotAdvanceBackupMaintenance(t *testing.T) {
	api := newStoreTestDatabase(t, "")
	job, err := api.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "retention"})
	if err != nil {
		t.Fatal(err)
	}
	if err := api.WithAPIWorkspaceMaintenance(t.Context(), func(queue APIStorageMaintenanceQueue, includeBackup bool) error {
		if includeBackup {
			t.Fatal("workspace-only executor was admitted to the backup queue")
		}
		if _, err := queue.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "longhorn-reconcile", Execute: true}); !errors.Is(err, ErrConflict) {
			t.Fatalf("workspace queue could schedule Longhorn reconciliation: %v", err)
		}
		job.Status, job.Attempts = "running", 1
		if err := queue.SaveStorageMaintenanceJob(job, job.UpdatedAt); !errors.Is(err, ErrConflict) {
			t.Fatalf("workspace queue could claim backup retention: %v", err)
		}
		job.Kind = "transfer-expiry"
		if err := queue.SaveStorageMaintenanceJob(job, job.UpdatedAt); !errors.Is(err, ErrConflict) {
			t.Fatalf("workspace queue could change the kind of a backup job: %v", err)
		}
		_, err := queue.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "transfer-expiry", Execute: true})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if observed, err := api.GetStorageMaintenanceJob(job.ID); err != nil || observed.Status != "queued" || observed.Attempts != 0 {
		t.Fatalf("the API no longer sees the original backup intent: %+v, %v", observed, err)
	}
}
