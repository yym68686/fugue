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

func releaseWorkspaceRetirementForTest(t *testing.T, db *Store, job model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	t.Helper()
	err := db.WithAPIWorkspaceMaintenance(t.Context(), func(q APIStorageMaintenanceQueue, _ bool) error {
		var err error
		job, err = q.ReleaseDataWorkspaceRetirement(job)
		return err
	})
	return job, err
}

func finalizeWorkspaceRetirementForTest(t *testing.T, db *Store, job model.StorageMaintenanceJob) error {
	t.Helper()
	return db.WithAPIWorkspaceMaintenance(t.Context(), func(q APIStorageMaintenanceQueue, _ bool) error {
		locked, err := q.WithDataReferenceLock(t.Context(), func() error {
			return q.FinalizeDataWorkspaceRetirementLocked(job)
		})
		if err == nil && !locked {
			return ErrConflict
		}
		return err
	})
}

func TestPostgresWorkspaceRetirementCannotCommitAfterMaintenanceSessionDies(t *testing.T) {
	const fixture = "workspace-retirement-session-loss"
	api := newStoreTestDatabase(t, fixture)
	peer := newStoreTestDatabase(t, fixture)
	tenant, err := api.CreateTenant("retirement-fixture")
	if err != nil {
		t.Fatal(err)
	}
	workspace, err := api.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "dataset"})
	if err != nil {
		t.Fatal(err)
	}
	job, err := api.BeginDataWorkspaceRetirement(workspace, model.DataWorkspaceRetirementOptions{}, "api-key", "fixture")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	err = api.WithAPIWorkspaceMaintenance(ctx, func(q APIStorageMaintenanceQueue, _ bool) error {
		var pid int
		if err := q.conn.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return err
		}
		var ended bool
		if err := peer.db.QueryRowContext(ctx, "SELECT pg_terminate_backend($1,5000)", pid).Scan(&ended); err != nil {
			return err
		}
		if !ended {
			t.Fatal("the fixture did not terminate the election session")
		}
		if locked, err := peer.WithAdvisoryLock(ctx, storageMaintenanceLock, func() error {
			if _, err := q.ReleaseDataWorkspaceRetirement(job); err == nil {
				t.Fatal("stale API released the workspace on another session")
			}
			if locked, err := q.WithDataReferenceLock(ctx, func() error {
				t.Fatal("stale API entered another reference critical section")
				return nil
			}); err == nil {
				t.Fatalf("stale API did not report loss of its election: refLockAcquired=%v", locked)
			}
			past := time.Now().Add(-time.Hour)
			final := job
			retirement := *job.WorkspaceRetirement
			retirement.ReclaimAfter = &past
			final.WorkspaceRetirement = &retirement
			// Simulate a finalizer already inside the callback when the
			// PostgreSQL session vanished.
			if err := q.FinalizeDataWorkspaceRetirementLocked(final); !errors.Is(err, sql.ErrConnDone) {
				t.Fatalf("stale API attempted finalization on another session: %v", err)
			}
			return nil
		}); err != nil || !locked {
			t.Fatalf("replacement cannot acquire the election: held=%v err=%v", locked, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.GetDataWorkspace(workspace.ID, "", true); err != nil {
		t.Fatal("stale API removed workspace metadata:", err)
	}
	if observed, err := peer.GetStorageMaintenanceJob(job.ID); err != nil || observed.WorkspaceRetirement.Phase != "evicting" {
		t.Fatalf("stale API changed retirement intent: %+v, %v", observed, err)
	}
	if resumed, err := releaseWorkspaceRetirementForTest(t, peer, job); err != nil || resumed.WorkspaceRetirement.Phase != "grace" {
		t.Fatalf("replacement could not resume the persisted intent: %+v, %v", resumed, err)
	}
}

func TestPostgresWorkspaceIdleCleanupOnlyAdvancesTheObservedTransfer(t *testing.T) {
	api := newStoreTestDatabase(t, "")
	ctx := t.Context()
	tenant, err := api.CreateTenant("idle-transfer-fixture")
	if err != nil {
		t.Fatal(err)
	}
	ws, err := api.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "dataset"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	before := now.Add(-30 * 24 * time.Hour)
	old := before.Add(-time.Hour)
	plan := []model.DataTransferPlanBlob{{ObjectKey: "fixture", UploadID: "fixture-upload"}}
	create := func(direction, status string, expires *time.Time) model.DataTransfer {
		t.Helper()
		transfer, err := api.CreateDataTransfer(model.DataTransfer{WorkspaceID: ws.ID, Direction: direction, Status: status, ExpiresAt: expires, PlanBlobs: plan})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := api.db.ExecContext(ctx, "UPDATE fugue_data_transfers SET updated_at=$2 WHERE id=$1", transfer.ID, old); err != nil {
			t.Fatal(err)
		}
		return transfer
	}
	eligible := create("upload", "planned", nil)
	notUpload := create("prewarm", "planned", nil)
	terminal := create("download", "canceled", nil)
	activeAuthorization := now.Add(time.Hour)
	stillAuthorized := create("upload", "planned", &activeAuthorization)
	if err := api.WithAPIWorkspaceMaintenance(ctx, func(q APIStorageMaintenanceQueue, _ bool) error {
		for _, id := range []string{notUpload.ID, terminal.ID, stillAuthorized.ID} {
			if _, err := q.CancelIdleDataTransfer(id, old, before, now); !errors.Is(err, ErrConflict) {
				t.Fatalf("ineligible transfer was accepted: %v", err)
			}
		}
		if _, err := q.CancelIdleDataTransfer(eligible.ID, old.Add(-time.Second), before, now); !errors.Is(err, ErrConflict) {
			t.Fatalf("stale observation was accepted: %v", err)
		}
		if err := q.ClearIdleDataTransferPlan(terminal.ID, old); !errors.Is(err, ErrConflict) {
			t.Fatalf("plan from a different cancellation was cleared: %v", err)
		}
		retired, err := q.CancelIdleDataTransfer(eligible.ID, old, before, now)
		if err != nil || retired.Status != "canceled" || retired.ErrorCode != "idle_retired" || len(retired.PlanBlobs) != 1 {
			t.Fatalf("cancellation lost the cleanup handle: %+v, %v", retired, err)
		}
		var pid int
		if err := q.conn.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return err
		}
		var ended bool
		if err := api.db.QueryRowContext(ctx, "SELECT pg_terminate_backend($1,5000)", pid).Scan(&ended); err != nil {
			return err
		}
		if !ended {
			t.Fatal("the fixture did not terminate the election session")
		}
		if err := q.ClearIdleDataTransferPlan(retired.ID, retired.UpdatedAt); err == nil {
			t.Fatalf("stale executor could clear a plan: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := api.WithAPIWorkspaceMaintenance(ctx, func(q APIStorageMaintenanceQueue, _ bool) error {
		return q.ClearIdleDataTransferPlan(eligible.ID, now)
	}); err != nil {
		t.Fatal(err)
	}
	if transfer, err := api.GetDataTransfer(eligible.ID); err != nil || len(transfer.PlanBlobs) != 0 || transfer.ErrorCode != "idle_retired" {
		t.Fatalf("replacement did not finish the original cancellation: %+v, %v", transfer, err)
	}
}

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
